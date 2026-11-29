import { describe, expect, it } from 'vitest'
import { defaultConfig, serializeConfig } from './useSettingsDraft'

function draft() {
  return JSON.parse(JSON.stringify(defaultConfig))
}

describe('useSettingsDraft 下载任务通道配置', () => {
  it('三类下载服务各自拥有独立的任务级并发默认值', () => {
    expect(defaultConfig.asmr_sync.max_concurrent_tasks).toBe(1)
    expect(defaultConfig.http_downloader.max_concurrent_tasks).toBe(1)
    expect(defaultConfig.baidu_netdisk.max_concurrent_tasks).toBe(1)
  })

  it('任务级并发与文件级并发保持不同字段，互不覆盖', () => {
    const payload = serializeConfig(draft())

    expect(payload.asmr_sync.max_concurrent_downloads).toBe(3)
    expect(payload.http_downloader.max_concurrent_downloads).toBe(3)
    expect(payload.baidu_netdisk.max_download_load).toBe(5)
    expect(payload.resource_budget.network_download).toBe(5)
  })

  it('保存时把非法任务并发钳制到各服务允许范围', () => {
    const config = draft()
    config.asmr_sync.max_concurrent_tasks = 0
    config.http_downloader.max_concurrent_tasks = 99
    config.baidu_netdisk.max_concurrent_tasks = -3

    const payload = serializeConfig(config)

    expect(payload.asmr_sync.max_concurrent_tasks).toBe(1)
    expect(payload.http_downloader.max_concurrent_tasks).toBe(16)
    expect(payload.baidu_netdisk.max_concurrent_tasks).toBe(1)
  })

  it('合法任务并发原样保留', () => {
    const config = draft()
    config.asmr_sync.max_concurrent_tasks = 4
    config.http_downloader.max_concurrent_tasks = 6
    config.baidu_netdisk.max_concurrent_tasks = 2

    const payload = serializeConfig(config)

    expect(payload.asmr_sync.max_concurrent_tasks).toBe(4)
    expect(payload.http_downloader.max_concurrent_tasks).toBe(6)
    expect(payload.baidu_netdisk.max_concurrent_tasks).toBe(2)
  })
})
