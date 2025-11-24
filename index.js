const { connect } = require('nats')
const Docker = require('dockerode')
const fs = require('fs')
const os = require('os')
const { loadRegistry } = require('./registry')

// --- CONFIGURATION ---
const NODE_REGISTRY = loadRegistry()
// In production, these come from ENV. In dev, defaults.
const NATS_URL = process.env.NATS_URL || 'nats://nats_server:4222'
const NETWORK_NAME = process.env.NETWORK_NAME || 'flowrunner_net'
const DOCKER_SOCKET = process.env.DOCKER_SOCKET_PATH || '/var/run/docker.sock'

const docker = new Docker({ socketPath: DOCKER_SOCKET })
let nc

// --- WORKER SPAWNER (POD PATTERN) ---
async function ensureWorkerRunning(nodeId, nodeType) {
	const spec = NODE_REGISTRY[nodeType]
	if (!spec) {
		console.error(`❌ Unknown Node Type: ${nodeType}`)
		return
	}

	const userContainerName = `worker_${nodeId}_app`
	const sidecarContainerName = `worker_${nodeId}_sidecar`
	const shortId = nodeId.split('-')[0]

	// Labels needed for Garbage Collection
	const commonLabels = {
		app_name: 'flowrunner',
		node_id: nodeId,
	}

	// ---------------------------------------------------------
	// 1. SPAWN SIDECAR FIRST (The "Network Host")
	// ---------------------------------------------------------
	// The sidecar now owns the network namespace and connects to the platform
	let isSidecarRunning = false
	let sidecar
	try {
		const c = docker.getContainer(sidecarContainerName)
		const d = await c.inspect()
		if (d.State.Running) isSidecarRunning = true
		else await c.remove({ force: true })
	} catch (e) {}

	// Prepare Ports (from Spec) - Sidecar will hold these now
	const portBindings = spec.deployment?.ports || {}
	const exposedPorts = {}
	Object.keys(portBindings).forEach((p) => (exposedPorts[p] = {}))

	if (!isSidecarRunning) {
		console.log(`🏗️  Spawning Sidecar for: ${spec.name} (${nodeId})`)
		try {
			sidecar = await docker.createContainer({
				Image: 'my-platform/sidecar',
				name: sidecarContainerName,
				Labels: commonLabels,
				Env: [
					`NODE_ID=${nodeId}`,
					`NATS_URL=${NATS_URL}`, // Sidecar talks to NATS
				],
				HostConfig: {
					//AutoRemove: true,
					PortBindings: portBindings, // Sidecar now holds the ports (e.g. SMTP 2525)
					NetworkMode: NETWORK_NAME, // Sidecar joins the bridge network
				},
				ExposedPorts: exposedPorts,
			})
			await sidecar.start()
		} catch (err) {
			if (err.statusCode !== 409) {
				console.error(
					`❌ Spawn Error (Sidecar) ${nodeId}:`,
					err.message
				)
				return
			}
		}
	}

	attachLogs(sidecar, `sidecar:${shortId}`)

	// ---------------------------------------------------------
	// 2. SPAWN AUXILIARY CONTAINERS (e.g., MongoDB, Redis)
	// ---------------------------------------------------------
	// These share the sidecar's network namespace (same pod)
	// They are implementation details of this worker, invisible to the platform
	const auxiliaryContainers = spec.auxiliary_containers || []
	for (const auxSpec of auxiliaryContainers) {
		const auxContainerName = `worker_${nodeId}_${auxSpec.name}`
		let isAuxRunning = false

		try {
			const c = docker.getContainer(auxContainerName)
			const d = await c.inspect()
			if (d.State.Running) isAuxRunning = true
			else await c.remove({ force: true })
		} catch (e) {}

		if (!isAuxRunning) {
			console.log(`   + Attaching ${auxSpec.name}...`)

			// Prepare volumes
			const binds = []
			const volumeNames = []
			if (auxSpec.volumes) {
				for (const vol of auxSpec.volumes) {
					if (vol.type === 'volume') {
						const volumeName = `${nodeId}_${vol.name}`
						volumeNames.push(volumeName)
						binds.push(`${volumeName}:${vol.mount}`)

						// Ensure volume exists
						try {
							await docker.getVolume(volumeName).inspect()
						} catch (e) {
							await docker.createVolume({ Name: volumeName })
						}
					}
				}
			}

			try {
				const auxContainer = await docker.createContainer({
					Image: auxSpec.image,
					name: auxContainerName,
					Labels: commonLabels,
					HostConfig: {
						NetworkMode: `container:${sidecarContainerName}`,
						Binds: binds,
					},
				})
				await auxContainer.start()
				attachLogs(auxContainer, `${auxSpec.name}:${shortId}`)
			} catch (err) {
				if (err.statusCode !== 409) {
					console.error(
						`❌ Spawn Error (${auxSpec.name}) ${nodeId}:`,
						err.message
					)
				}
			}
		}
	}

	// ---------------------------------------------------------
	// 3. SPAWN USER APP (Isolated Worker - No Network Access)
	// ---------------------------------------------------------
	let appContainer = docker.getContainer(userContainerName)
	let isAppRunning = false
	try {
		const c = docker.getContainer(userContainerName)
		const d = await c.inspect()
		if (d.State.Running) isAppRunning = true
		else await c.remove({ force: true })
	} catch (e) {}

	if (!isAppRunning) {
		console.log(`   + Attaching Worker (network isolated)...`)

		// Prepare Env (System + Spec)
		const systemEnv = [
			`NODE_ID=${nodeId}`,
			`SIDECAR_URL=http://localhost:3500/publish`,
			`PORT=80`,
		]
		const customEnvObj = spec.deployment?.env || {}
		const customEnv = Object.entries(customEnvObj).map(
			([k, v]) => `${k}=${v}`
		)
		const finalEnv = [...systemEnv, ...customEnv]

		try {
			appContainer = await docker.createContainer({
				Image: spec.docker_image,
				name: userContainerName,
				Labels: commonLabels,
				Env: finalEnv,
				HostConfig: {
					//AutoRemove: true,
					// 👇 WORKER SHARES SIDECAR'S NETWORK NAMESPACE 👇
					// Worker has NO direct network access to platform services
					// Can only reach: localhost (sidecar on :3500)
					NetworkMode: `container:${sidecarContainerName}`,
				},
			})
			await appContainer.start()
		} catch (err) {
			// Handle Race Condition (Error 409)
			if (err.statusCode !== 409) {
				console.error(`❌ Spawn Error (App) ${nodeId}:`, err.message)
				return
			}
		}
	}

	attachLogs(appContainer, `${spec.type}:${shortId}`)
}

// --- GRAPH COMPILER ---
// Transforms a UI Graph (Nodes + Edges) into Worker Configurations
function compileGraph(flowData) {
	const workerConfigs = {}

	// 1. Initialize empty config for every node
	flowData.nodes.forEach((node) => {
		workerConfigs[node.id] = {
			id: node.id,
			type: node.type,
			inputs: {},
			outputs: {},
		}
	})

	// 2. Turn Edges into "Invisible Wires"
	flowData.edges.forEach((edge) => {
		const wireTopic = `wire.${edge.id}`

		// Map Source Output
		if (workerConfigs[edge.source]) {
			workerConfigs[edge.source].outputs[edge.sourceHandle] = wireTopic
		}

		// Map Target Input
		if (workerConfigs[edge.target]) {
			workerConfigs[edge.target].inputs[edge.targetHandle] = wireTopic
		}
	})

	return workerConfigs
}

// --- RECONCILIATION LOOP ---
let isReconciling = false
let reconciliationQueued = false
let lastValidFlow = null

// Helper to safely read and parse flow.json
function readFlowSafe() {
	try {
		const rawData = fs.readFileSync('./flow.json', 'utf8')
		const flow = JSON.parse(rawData)
		lastValidFlow = flow // Cache valid version
		return flow
	} catch (e) {
		// If parse fails, return last valid version
		if (lastValidFlow) {
			console.log('⚠️  Using cached flow (current file has errors)')
			return lastValidFlow
		}
		throw e // No cached version, propagate error
	}
}

async function applyFlow() {
	// Prevent concurrent reconciliation
	if (isReconciling) {
		console.log('⏳ Reconciliation already in progress, queuing...')
		reconciliationQueued = true
		return
	}

	isReconciling = true
	console.log('🔄 Reading flow.json and applying changes...')

	try {
		// Read flow.json (uses cached version if parse fails)
		const flow = readFlowSafe()
		const configs = compileGraph(flow)
		const activeNodeIds = Object.keys(configs)

		// 1. GARBAGE COLLECTION - Containers ONLY
		// We kill ANY container with our label that isn't in the active list
		// NOTE: Volumes are NEVER auto-deleted to prevent data loss
		const runningContainers = await docker.listContainers({
			filters: '{"label": ["app_name=flowrunner"]}',
		})

		for (const containerInfo of runningContainers) {
			const runningId = containerInfo.Labels['node_id']
			if (!activeNodeIds.includes(runningId)) {
				console.log(`🗑️  Killing Orphan: ${containerInfo.Names[0]}`)
				const container = docker.getContainer(containerInfo.Id)
				await container.remove({ force: true })
				// IMPORTANT: We do NOT delete volumes here!
				// Volumes persist to allow:
				// - Recovery from crashes
				// - Node re-addition to flow
				// - Data preservation across restarts
			}
		}

		// 2. APPLY CONFIGS
		// First, spawn all containers
		for (const nodeId of activeNodeIds) {
			const config = configs[nodeId]
			// A. Ensure both containers exist
			await ensureWorkerRunning(nodeId, config.type)
		}

		// Send configs via JetStream for persistence (will queue until sidecars subscribe)
		for (const nodeId of activeNodeIds) {
			const config = configs[nodeId]

			// B. Send Config (NATS) -> Sidecar picks this up
			const configTopic = `system.config.${nodeId}`
			await nc.jetstream().publish(
				configTopic,
				JSON.stringify({
					inputs: config.inputs,
					outputs: config.outputs,
				})
			)
			console.log(
				`📡 Config sent to ${nodeId}: ${JSON.stringify(config)}`
			)
		}
	} catch (e) {
		console.error('❌ Error applying flow:', e.message)
		console.error(
			'   → Retaining previous state until valid flow.json is provided'
		)
	} finally {
		isReconciling = false

		// If reconciliation was queued during this run, trigger it now
		if (reconciliationQueued) {
			reconciliationQueued = false
			console.log('🔄 Running queued reconciliation...')
			// Use setImmediate to avoid deep call stack
			setImmediate(() => applyFlow())
		}
	}
}

// --- MAIN STARTUP ---
async function main() {
	try {
		// Connect NATS
		nc = await connect({ servers: NATS_URL })
		console.log('✅ NATS Connected')

		// Ensure Stream
		const jsm = await nc.jetstreamManager()
		try {
			await jsm.streams.info('FLOW_STREAM')
		} catch {
			await jsm.streams.add({
				name: 'FLOW_STREAM',
				subjects: ['wire.>', 'system.config.>'],
				storage: 'file',
				retention: 'workqueue',
			})
		}

		// Note: Discovery mechanism removed for simplicity
		// Config is now pushed immediately after container spawn

		// Start
		await applyFlow()

		// Hot Reload - No debouncing needed (will be frontend-generated)
		// Invalid JSON is gracefully handled with retry logic
		fs.watch('./flow.json', (eventType) => {
			if (eventType === 'change') {
				console.log('📝 File changed. Reloading...')
				applyFlow()
			}
		})
	} catch (e) {
		console.error('Startup Error:', e)
	}
}

// Cleanup on Exit
async function shutdown() {
	console.log('\n🛑 Shutting down...')

	// Remove all containers with our label
	const containers = await docker.listContainers({
		filters: '{"label": ["app_name=flowrunner"]}',
	})

	console.log(`   Removing ${containers.length} containers...`)
	await Promise.all(
		containers.map((c) => docker.getContainer(c.Id).remove({ force: true }))
	)

	// Volumes are NEVER auto-deleted (prevents data loss)
	// To manually clean volumes: docker volume prune -f
	console.log('   ℹ️  Volumes preserved (manual: docker volume prune -f)')

	console.log('✅ Cleanup complete')
	process.exit(0)
}

// Helper to pipe Docker logs to Console
async function attachLogs(container, tag) {
	try {
		const stream = await container.logs({
			follow: true,
			stdout: true,
			stderr: true,
		})
		stream.on('data', (c) => {
			const line = c.toString('utf8').trim()
			if (line.length > 2) {
				// Ignore empty lines
				console.log(`[${tag}] ${line}`)
			}
		})
	} catch (e) {
		// Container might have died immediately or is already attached
	}
}
process.on('SIGINT', shutdown)
process.on('SIGTERM', shutdown)

main()
