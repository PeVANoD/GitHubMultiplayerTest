const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const { spawn } = require('node:child_process');

function locateGodot() {
  const home = os.homedir();
  const configPath = path.join(__dirname, '..', 'godot-local.json');
  let config = {};
  try { config = JSON.parse(fs.readFileSync(configPath, 'utf8')); } catch {}
  const project = process.env.GODOT_PROJECT || config.project || path.join(home, 'Documents', 'ChatGPT', 'Кровь на часовой башне');
  const desktop = path.join(home, 'Desktop');
  const candidates = [process.env.GODOT_BIN, config.executable, path.join(desktop, 'Godot_v4.7.2-stable_win64.exe')];
  const executable = candidates.find(p => p && fs.existsSync(p));
  if (!executable || !fs.existsSync(path.join(project, 'project.godot')) || !fs.existsSync(path.join(project, 'network', 'web_host.tscn'))) {
    throw Error('Godot or game project not found. Set GODOT_BIN and GODOT_PROJECT or create godot-local.json.');
  }
  return { executable, project };
}

function startGodot(log) {
  const { executable, project } = locateGodot();
  const child = spawn(executable, ['--headless', '--path', project, 'res://network/web_host.tscn'], {
    cwd: project, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe']
  });
  const ready = new Promise((resolve, reject) => {
    let tail = '';
    const timer = setTimeout(() => reject(Error('Godot host startup timed out. Check server.log.')), 30000);
    child.stdout.on('data', chunk => {
      log.write(chunk);
      tail = (tail + chunk.toString()).slice(-8192);
      if (tail.includes('CLOCKTOWER_HOST_READY')) { clearTimeout(timer); resolve(); }
    });
    child.stderr.on('data', chunk => log.write(chunk));
    child.once('error', e => { clearTimeout(timer); reject(e); });
    child.once('exit', code => { clearTimeout(timer); reject(Error('Godot host exited: ' + code)); });
  });
  return { child, ready };
}

module.exports = { startGodot };
