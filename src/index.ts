import { isAbsolute } from 'node:path'
import type { Context } from 'cordis'
import { replayBufferActive, saveReplayBuffer } from './lib/obs-replay.ts'
import { archiveReplay, replayReference } from '@auto-mas/plugin-sdk/server/replay-artifacts'
import { database, ui, type Feature, type FeatureRuntime } from '@auto-mas/plugin-sdk/server/features'
import { Schema } from '@auto-mas/plugin-sdk/server/schema'

const Config = Schema.object({
  port: Schema.natural().min(1).max(65535).default(4455).description('本机 OBS WebSocket 5 端口。'),
  password: Schema.string().role('secret').default('').description('OBS WebSocket 密码。'),
  outputDirectory: Schema.path().role('path', { directory: true }).default('').description('OBS 实际写入重放文件的后端本机目录。'),
  maxFileMiB: Schema.natural().min(1).max(2048).default(256).description('每段回放大小上限（MiB）。'),
  maxArchiveMiB: Schema.natural().min(1).max(32768).default(2048).description('Cordis 的回放归档空间上限（MiB）。'),
})

const MiB = 1024 * 1024

export default function createFeature({ dataDir, publish }: FeatureRuntime): Feature {
  return {
    id: 'obs-replay', name: 'OBS 失败回放', description: '从本机 OBS 保存失败任务的重放缓冲区，并附到运行历史。',
    component: {
      Config, inject: ['mas.database', 'mas.runner', 'mas.ui'], apply(ctx: Context, config: ReturnType<typeof Config>) {
        const data = database(ctx)
        const lifecycle = new AbortController()
        const logger = ctx.logger('obs-replay')
        let pending: Promise<void> | undefined
        let lastResult = '尚未尝试'
        const configured = () => !!config.password && isAbsolute(config.outputDirectory)
        const report = (message: string) => { lastResult = message; publish() }
        ctx.on('mas/run-finished', async run => {
          if (run.status !== 'error' || lifecycle.signal.aborted) return
          try {
            if (await replayReference(data, run.id) || lifecycle.signal.aborted) return
          } catch (error) {
            logger.warn('无法读取运行 %s 的回放记录：%s', run.id, error instanceof Error ? error.message : String(error))
            return
          }
          if (!configured()) {
            logger.debug('没有设置 OBS 密码或回放目录，不保存运行 %s 的回放', run.id)
            report('请设置本机 OBS WebSocket 密码和回放目录')
            return
          }
          if (pending) {
            logger.info('已有回放正在归档，跳过运行 %s 的回放', run.id)
            return
          }
          report('正在保存回放')
          const signal = AbortSignal.any([lifecycle.signal, AbortSignal.timeout(45_000)])
          pending = saveReplayBuffer(config, signal).then(saved => archiveReplay(data, dataDir, config.outputDirectory, run.id, saved, {
            file: config.maxFileMiB * MiB, total: config.maxArchiveMiB * MiB,
          }, signal)).then(() => {
            logger.info('运行 %s 的回放已归档', run.id)
            report('回放已归档')
          }).catch(error => {
            if (lifecycle.signal.aborted) return
            const message = error instanceof Error ? error.message : String(error)
            logger.warn('运行 %s 的回放未能保存：%s', run.id, message)
            report(message)
          }).finally(() => { pending = undefined })
        })
        ctx.effect(() => async () => {
          lifecycle.abort()
          await pending
        })

        ui(ctx).panel(ctx, 'obs-replay', [
          { type: 'metrics', title: 'OBS 回放状态', query: 'obs-replay.status' },
          { type: 'form', title: 'OBS 连接检查', action: 'obs-replay.check', submitLabel: '检查重放缓冲区', fields: [], result: true },
        ], {
          'obs-replay.status': () => [{ label: '连接配置', value: configured() ? '已设置' : '待设置' },
            { label: '最近归档结果', value: lastResult }],
        }, {
          'obs-replay.check': async () => {
            if (!configured()) throw new Error('请设置本机 OBS WebSocket 密码和回放目录')
            const active = await replayBufferActive(config, lifecycle.signal)
            return { 'OBS WebSocket': '已连接', '重放缓冲区': active ? '运行中' : '尚未运行' }
          },
        })
      },
    },
  }
}
