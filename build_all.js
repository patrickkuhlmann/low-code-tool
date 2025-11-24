const { execSync } = require('child_process')
const fs = require('fs')
const path = require('path')

const workersDir = path.join(__dirname, 'workers')
const folders = fs.readdirSync(workersDir)

// 1. Build Sidecar First
console.log('📦 Building Sidecar...')
execSync('docker build -t my-platform/sidecar ./platform/sidecar', {
	stdio: 'inherit',
})

// 2. Build Plugins
folders.forEach((folder) => {
	const specPath = path.join(workersDir, folder, 'node-spec.json')
	if (fs.existsSync(specPath)) {
		const spec = JSON.parse(fs.readFileSync(specPath))

		console.log(`\n🔨 Building ${spec.name} (${spec.docker_image})...`)
		try {
			execSync(
				`docker build -t ${spec.docker_image} ./workers/${folder}`,
				{ stdio: 'inherit' }
			)
		} catch (e) {
			console.error(`❌ Failed to build ${folder}`)
		}
	}
})

console.log('\n✅ All Workers Built!')
