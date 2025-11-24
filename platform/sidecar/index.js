const { connect, StringCodec, AckPolicy, DeliverPolicy, consumerOpts } = require('nats')
const express = require('express')
const http = require('http')

const sc = StringCodec()
const NODE_ID = process.env.NODE_ID
const APP_PORT = 80
const SIDECAR_PORT = 3500

async function main() {
	// Retry loop for NATS connection
	let nc
	while (true) {
		try {
			console.log(`⏳ Connecting to ${process.env.NATS_URL}...`)
			nc = await connect({ servers: process.env.NATS_URL })
			console.log(`🤖 Sidecar ${NODE_ID} online.`)
			break
		} catch (e) {
			console.log(`   -> Retrying in 3s...`)
			await new Promise((r) => setTimeout(r, 3000))
		}
	}

	const js = await nc.jetstream()
	const jsm = await nc.jetstreamManager()

	// --- OUTBOUND (HTTP API) ---
	const app = express()
	app.use(express.json())

	let currentConfig = { outputs: {} }

	app.post('/publish', async (req, res) => {
		const { output, data } = req.body
		const topic = currentConfig.outputs[output || 'default']

		if (topic) {
			console.log(`📤 Publishing to ${topic}`)
			await js.publish(topic, sc.encode(JSON.stringify(data)))
			res.json({ status: 'ok' })
		} else {
			res.status(400).json({ error: 'No wire connected' })
		}
	})

	app.listen(SIDECAR_PORT, () =>
		console.log(`   -> API active on port ${SIDECAR_PORT}`)
	)

	// Subscribe to config messages via JetStream using ordered consumer (push-based, no polling)
	const configConsumerName = `config-consumer-${NODE_ID}`

	let activeConsumer = null
	let consumerName = `consumer-${NODE_ID}` // Fixed durable consumer name
	let activeMessages = null

	// Create a durable consumer for config messages to ensure delivery
	try {
		await jsm.consumers.add('FLOW_STREAM', {
			durable_name: configConsumerName,
			filter_subject: `system.config.${NODE_ID}`,
			ack_policy: AckPolicy.Explicit,
			deliver_policy: DeliverPolicy.All,
		})
		console.log(`   -> Config consumer created`)
	} catch (err) {
		// Consumer might already exist
		console.log(`   -> Config consumer exists`)
	}

	// Get the consumer and start consuming messages
	const configConsumer = await js.consumers.get('FLOW_STREAM', configConsumerName)
	const configMessages = await configConsumer.consume()

	// Listen for config messages (pushed automatically, no polling needed)
	;(async () => {
		for await (const m of configMessages) {
			const config = JSON.parse(sc.decode(m.data))
			currentConfig = config
			m.ack()

			console.log(
				`⚙️  Config received: inputs=${JSON.stringify(
					config.inputs
				)}, outputs=${JSON.stringify(config.outputs)}`
			)

			const inputWire = config.inputs?.default
			if (inputWire) {
				console.log(`   -> Wired input: ${inputWire}`)

				// Stop previous consumer iteration if exists
				if (activeMessages) {
					try {
						console.log(
							`   -> Stopping previous message consumer...`
						)
						await activeMessages.close()
					} catch (e) {
						console.error(
							`   -> Error closing messages: ${e.message}`
						)
					}
					activeMessages = null
				}

				// Close and delete old consumer if it exists
				if (activeConsumer) {
					try {
						console.log(`   -> Cleaning up old consumer...`)
						// Check if consumer exists before deleting
						const consumerInfo = await jsm.consumers.info('FLOW_STREAM', consumerName)
						if (consumerInfo) {
							await activeConsumer.delete()
						}
					} catch (e) {
						// Consumer might not exist, that's ok
						console.log(`   -> Old consumer cleanup: ${e.message}`)
					}
					activeConsumer = null
				}

				// 👇 DURABLE JETSTREAM CONSUMER WITH CRASH RESILIENCE 👇
				try {
					console.log(
						`   -> Creating durable consumer for ${inputWire}...`
					)

					// Subscribe with pull consumer for message processing
					const consumer = await js.consumers.get(
						'FLOW_STREAM',
						consumerName
					).catch(async () => {
						// Consumer doesn't exist, create it
						await jsm.consumers.add('FLOW_STREAM', {
							durable_name: consumerName,
							filter_subject: inputWire,
							ack_policy: AckPolicy.Explicit,
							deliver_policy: DeliverPolicy.All,
							ack_wait: 30_000_000_000, // 30 seconds in nanoseconds
							max_deliver: 5,
						})
						return await js.consumers.get('FLOW_STREAM', consumerName)
					})

					activeConsumer = consumer
					console.log(`   -> Durable consumer ready: ${consumerName}`)

					console.log(`   -> Starting message consumption...`)

					// Consume messages continuously using pull consumer
					activeMessages = await consumer.consume({
						max_messages: 1000,
						expires: 3600000, // 1 hour
					})
					;(async () => {
						try {
							for await (const msg of activeMessages) {
								console.log(
									`📥 Received message on ${inputWire}`
								)

								try {
									const payload = JSON.parse(
										sc.decode(msg.data)
									)
									await postToUser(payload)
									msg.ack()
									console.log(
										`   ✅ Message processed and ACKed`
									)
								} catch (e) {
									console.error(
										`❌ Processing failed: ${e.message}`
									)
									msg.nak() // Negative acknowledgment to retry
								}
							}
						} catch (err) {
							// Consumer was closed intentionally or errored
							console.log(
								`   -> Message loop ended: ${err.message}`
							)
						}
					})()
				} catch (err) {
					console.error('   -> Subscription Failed:', err.message)
				}
			}
		}
	})()

	// Discovery mechanism removed - orchestrator pushes config after spawn

	// Graceful shutdown handler
	process.on('SIGTERM', async () => {
		console.log('🛑 Received SIGTERM, cleaning up...')
		try {
			// Close active consumer
			if (activeConsumer) {
				console.log('   -> Deleting JetStream consumer...')
				await activeConsumer.delete()
			}
			// Close message iteration
			if (activeMessages) {
				await activeMessages.close()
			}
			// Close NATS connection
			await nc.close()
			console.log('✅ Cleanup complete')
		} catch (e) {
			console.error('❌ Cleanup error:', e.message)
		}
		process.exit(0)
	})

	process.on('SIGINT', async () => {
		console.log('🛑 Received SIGINT, cleaning up...')
		try {
			if (activeConsumer) {
				await activeConsumer.delete()
			}
			if (activeMessages) {
				await activeMessages.close()
			}
			await nc.close()
		} catch (e) {
			console.error('❌ Cleanup error:', e.message)
		}
		process.exit(0)
	})
}

function postToUser(data) {
	return new Promise((resolve, reject) => {
		console.log(`   -> POSTing to 127.0.0.1:${APP_PORT}...`) // <--- DEBUG 1
		const req = http.request(
			{
				hostname: '127.0.0.1', // Force IPv4
				port: APP_PORT,
				path: '/',
				method: 'POST',
				headers: {
					'Content-Type': 'application/json',
					'Content-Length': Buffer.byteLength(JSON.stringify(data)),
				},
			},
			(res) => {
				if (res.statusCode >= 200 && res.statusCode < 300) {
					console.log(`   -> User App responded: ${res.statusCode}`) // <--- DEBUG 2
					resolve()
				} else {
					reject(new Error(`Status ${res.statusCode}`))
				}
			}
		)
		req.on('error', (err) => {
			console.error(`   -> Network Error: ${err.code} (${err.message})`) // <--- DEBUG 3
			reject(err)
		})
		req.write(JSON.stringify(data))
		req.end()
	})
}

main()
