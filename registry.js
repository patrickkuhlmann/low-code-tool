const fs = require('fs')
const path = require('path')

function loadRegistry() {
	const registry = {}
	const workersDir = path.join(__dirname, 'workers')

	// 1. Scan the /workers directory
	if (fs.existsSync(workersDir)) {
		const folders = fs.readdirSync(workersDir)

		folders.forEach((folder) => {
			const specPath = path.join(workersDir, folder, 'node-spec.json')

			// 2. If a spec exists, load it
			if (fs.existsSync(specPath)) {
				try {
					const raw = fs.readFileSync(specPath)
					const spec = JSON.parse(raw)

					// 3. Save to memory map using the "type" as key
					registry[spec.type] = spec
					console.log(`🧩 Loaded Plugin: ${spec.name} (${spec.type})`)
				} catch (e) {
					console.error(
						`❌ Failed to load spec for ${folder}:`,
						e.message
					)
				}
			}
		})
	}
	return registry
}

module.exports = { loadRegistry }
