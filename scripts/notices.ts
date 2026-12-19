// Include the license texts of parser modules bundled only into ./diagnostics.
import { existsSync, readFileSync, unlinkSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
const meta = 'dist/diagnostics.meta.json';
const { inputs } = JSON.parse(readFileSync(meta, 'utf8'));
const notices = new Map<string, string>();
for (const file of Object.keys(inputs)) {
	if (!file.includes('node_modules')) continue;
	let dir = dirname(resolve(file));
	while (!existsSync(join(dir, 'package.json')) && dir !== dirname(dir))
		dir = dirname(dir);
	const { name, version } = JSON.parse(
		readFileSync(join(dir, 'package.json'), 'utf8')
	);
	const license = [
		'LICENSE',
		'LICENSE.md',
		'LICENSE.txt',
		'license',
		'license.md',
		'LICENSE-MIT.txt'
	].find((n) => existsSync(join(dir, n)));
	if (!license) throw Error('Missing bundled notice for ' + name);
	notices.set(name + '@' + version, readFileSync(join(dir, license), 'utf8'));
}
if (!notices.size) throw Error('Missing parser notices');
writeFileSync(
	'dist/diagnostics.NOTICES.txt',
	[...notices]
		.sort()
		.map(([key, value]) => key + '\n' + value)
		.join('\n\n')
);
unlinkSync(meta);
