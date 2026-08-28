#!/usr/bin/env node
import { execFile } from 'node:child_process';
import { realpathSync } from 'node:fs';
import { promises as fsp } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

async function git(args, cwd = undefined) {
  try {
    return await execFileAsync('git', args, { cwd, maxBuffer: 16 * 1024 * 1024 });
  } catch (error) {
    const detail = [error.stderr, error.stdout, error.message].filter(Boolean).join('\n').trim();
    throw new Error(`git ${args.join(' ')} 失败${detail ? `：\n${detail}` : ''}`);
  }
}

function validateManifest(manifest) {
  if (manifest?.schema !== 'go-task-monitor/pipeline-checkpoint' || Number(manifest?.version) !== 1) {
    throw new Error('pipeline-checkpoint.json 版本不受支持');
  }
  if (!/^https:\/\/github\.com\/[^/\s]+\/[^/\s]+\.git$/i.test(String(manifest.cloneUrl || ''))) {
    throw new Error('检查点 cloneUrl 不是 GitHub HTTPS 地址');
  }
  if (!/^[a-f0-9]{40}$/i.test(String(manifest.main?.commit || ''))) throw new Error('检查点 main commit 不合法');
  if (!Array.isArray(manifest.bugs) || !manifest.bugs.length) throw new Error('检查点没有 Bug 基线');
  for (const bug of manifest.bugs) {
    if (!Number.isInteger(Number(bug.bugIndex)) || !/^[a-f0-9]{40}$/i.test(String(bug.commit || ''))) throw new Error('检查点 Bug 映射不合法');
    if (!/^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$/.test(String(bug.branch || ''))) throw new Error('检查点 Bug 分支不合法');
  }
  return manifest;
}

async function cloneAndVerify(cloneUrl, branch, commit, destination) {
  await git(['clone', '--quiet', '--single-branch', '--branch', branch, cloneUrl, destination]);
  const head = (await git(['rev-parse', 'HEAD'], destination)).stdout.trim();
  if (head !== commit) throw new Error(`${branch} 提交不匹配：${head} != ${commit}`);
}

export async function restorePortableCheckpoint(manifestFile, targetDirectory) {
  const manifest = validateManifest(JSON.parse(await fsp.readFile(manifestFile, 'utf8')));
  const target = path.resolve(targetDirectory);
  if (await fsp.stat(target).catch(() => null)) throw new Error(`恢复目标已存在：${target}`);
  await fsp.mkdir(target, { recursive: true });
  try {
    await cloneAndVerify(manifest.cloneUrl, manifest.main.branch, manifest.main.commit, path.join(target, 'project'));
    for (const bug of manifest.bugs) {
      await cloneAndVerify(manifest.cloneUrl, bug.branch, bug.commit, path.join(target, `bug-base-bug${bug.bugIndex}`));
    }
    const summary = {
      schema: manifest.schema,
      version: manifest.version,
      restoredAt: new Date().toISOString(),
      repository: manifest.repository,
      jobId: manifest.jobId,
      taskType: manifest.taskType,
      main: manifest.main,
      bugs: manifest.bugs.map(({ bugIndex, bugSource, branch, aliasBranch, commit, userQueryReview }) => ({ bugIndex, bugSource, branch, aliasBranch, commit, userQueryReview })),
    };
    await fsp.writeFile(path.join(target, 'RESTORED_CHECKPOINT.json'), `${JSON.stringify(summary, null, 2)}\n`, 'utf8');
    return { target, repository: manifest.repository, jobId: manifest.jobId, mainCommit: manifest.main.commit, bugCount: manifest.bugs.length };
  } catch (error) {
    await fsp.rm(target, { recursive: true, force: true });
    throw error;
  }
}

export async function main(args = process.argv.slice(2)) {
  const scriptDirectory = path.dirname(fileURLToPath(import.meta.url));
  const manifestFile = path.resolve(args[1] || path.join(scriptDirectory, 'pipeline-checkpoint.json'));
  const target = path.resolve(args[0] || path.join(process.cwd(), 'restored-pipeline-project'));
  const result = await restorePortableCheckpoint(manifestFile, target);
  process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
  return result;
}

const isMain = process.argv[1]
  && realpathSync(fileURLToPath(import.meta.url)) === realpathSync(process.argv[1]);
if (isMain) {
  main().catch((error) => {
    console.error(error.stack || error.message);
    process.exitCode = 1;
  });
}
