import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { reactive } from 'vue'
import { describe, expect, it, vi } from 'vitest'
import { mount } from '@vue/test-utils'

import SubtitleConfigRail from './SubtitleConfigRail.vue'

const apiClient = { interceptors: { response: { use: vi.fn() } } }
vi.mock('axios', () => ({
  default: {
    create: vi.fn(() => apiClient),
    isCancel: vi.fn(error => error?.axiosCanceled === true),
  },
}))

const { rjSubtitleApi } = await import('../../../api/index.js')

function makeCtx(publishMode) {
  const subtitleOptions = reactive({
    namingStrategy: 'audio',
    subtitleFilterRules: [],
    aiMatchMode: 'rule_ai_auto',
    aiConfidenceThreshold: 85,
  })
  if (publishMode !== undefined) subtitleOptions.publishMode = publishMode
  const ctx = reactive({
    subtitleOptions,
    pairingAudioSelectedCount: 0,
    pairingSubtitleSelectedCount: 0,
    pairingPairCount: 0,
    treeSelectedCount: 0,
    treeVisibleCount: 0,
    treeSearchText: '',
    canClearSequenceSelection: false,
    canClearManualPairs: false,
    canOpenSubtitleInspectorFilterDeleteDialog: false,
    setSubtitleOption: vi.fn((key, value) => { ctx.subtitleOptions[key] = value }),
    clearSubtitleSequenceSelection: vi.fn(),
    clearSubtitleManualPairs: vi.fn(),
    openSubtitleInspectorFilterDeleteDialog: vi.fn(),
    addSubtitleFilterRule: vi.fn(),
    removeActiveSubtitleFilterRule: vi.fn(),
  })
  return ctx
}

function mountRail(ctx, mode) {
  return mount(SubtitleConfigRail, {
    props: { ctx, mode: mode || 'pairing' },
    global: { stubs: { AppDropdown: { template: '<div><slot /></div>' } } },
  })
}

function findFlatToggle(wrapper) {
  return wrapper.findAll('[role="switch"]').find(t => t.attributes('aria-label') === '平铺到音频根目录')
}

describe('SubtitleConfigRail 平铺到音频根目录 toggle（pairing 模式）', () => {
  it.each([
    ['publishMode 缺省（旧 localStorage 无该字段）', undefined],
    ['publishMode 显式为 subdir', 'subdir'],
  ])('%s：pairing 面板渲染 switch 且默认关闭', (_label, initialMode) => {
    const ctx = makeCtx(initialMode)
    const wrapper = mountRail(ctx)
    const toggle = findFlatToggle(wrapper)

    expect(toggle, 'pairing 分支必须渲染 aria-label=平铺到音频根目录 的 switch').toBeTruthy()
    expect(toggle.classes()).toContain('subtitle-switch')
    expect(toggle.classes()).not.toContain('checked')
    expect(toggle.attributes('aria-checked')).toBe('false')
    expect(toggle.attributes('title')).toContain('平铺已关闭')
    expect(wrapper.text()).toContain('字幕放 subtitles 子文件夹（默认）')
    expect(wrapper.text()).toContain('平铺 = 字幕直接写进音频所在目录，不会改动或删除音频文件。')
    expect(ctx.setSubtitleOption).not.toHaveBeenCalled()
  })

  it('点击切 flat，再次点击回 subdir，ctx 与 UI 状态同步', async () => {
    const ctx = makeCtx('subdir')
    const wrapper = mountRail(ctx)

    await findFlatToggle(wrapper).trigger('click')
    expect(ctx.setSubtitleOption).toHaveBeenCalledWith('publishMode', 'flat')
    expect(ctx.subtitleOptions.publishMode).toBe('flat')
    expect(findFlatToggle(wrapper).attributes('aria-checked')).toBe('true')
    expect(findFlatToggle(wrapper).classes()).toContain('checked')
    expect(findFlatToggle(wrapper).attributes('title')).toContain('平铺已开启')
    expect(wrapper.text()).toContain('字幕与音频同目录')

    await findFlatToggle(wrapper).trigger('click')
    expect(ctx.setSubtitleOption).toHaveBeenLastCalledWith('publishMode', 'subdir')
    expect(ctx.subtitleOptions.publishMode).toBe('subdir')
    expect(findFlatToggle(wrapper).attributes('aria-checked')).toBe('false')
    expect(findFlatToggle(wrapper).classes()).not.toContain('checked')
    expect(wrapper.text()).toContain('字幕放 subtitles 子文件夹（默认）')
  })

  it('可证伪：初始 publishMode=flat 时开关必须为开启态（状态由 ctx 派生，非硬编码）', () => {
    const ctx = makeCtx('flat')
    const wrapper = mountRail(ctx)
    const toggle = findFlatToggle(wrapper)

    expect(toggle.attributes('aria-checked')).toBe('true')
    expect(toggle.classes()).toContain('checked')
    expect(toggle.attributes('title')).toContain('平铺已开启')
    expect(wrapper.text()).toContain('字幕与音频同目录')
    expect(ctx.setSubtitleOption).not.toHaveBeenCalled()
  })

  it('非 pairing 模式不渲染平铺开关（渲染分支限定）', () => {
    const wrapper = mountRail(makeCtx('flat'), 'settings')
    expect(findFlatToggle(wrapper)).toBeFalsy()
  })
})
const files = {
  subtitleImport: resolve(process.cwd(), 'src/components/subtitle-import/SubtitleImportWorkbench.vue'),
  library: resolve(process.cwd(), 'src/views/Library.vue'),
}

function read(path) {
  return readFileSync(path, 'utf8')
}

// Extract the real normalize function from Library.vue and evaluate it, not just regex presence.
function extractNormalize(librarySource) {
  const match = librarySource.match(/function normalizeRJSubtitlePublishMode\s*\(value\)\s*\{[\s\S]*?\n\}/)
  expect(match, 'Library.vue must define normalizeRJSubtitlePublishMode').toBeTruthy()
  return new Function(match[0] + '\nreturn normalizeRJSubtitlePublishMode')()
}

function sliceCompleteCall(source, label) {
  const fnStart = source.search(/async function applySubtitleManualPairs\s*\(\)/)
  expect(fnStart, label + ' must define applySubtitleManualPairs').toBeGreaterThanOrEqual(0)
  const callStart = source.indexOf('rjSubtitleApi.completeManual(', fnStart)
  expect(callStart, label + '.applySubtitleManualPairs must call completeManual').toBeGreaterThan(fnStart)
  return source.slice(callStart, callStart + 2000)
}

function extractPublishModeExpr(callSlice, label) {
  const match = callSlice.match(/publishMode:\s*([^\n,]+)/)
  expect(match, label + ' completeManual payload must carry publishMode').toBeTruthy()
  return match[1].trim()
}
describe('两条 applySubtitleManualPairs 路径的 publishMode 传参（源码契约 + 可执行求值）', () => {
  const normalize = extractNormalize(read(files.library))

  it.each([
    ['SubtitleImportWorkbench.vue (/subtitle-import)', 'subtitleImport'],
    ['Library.vue (内嵌)', 'library'],
  ])('%s → completeManual 把 flat/subdir 正确映射', (label, fileKey) => {
    const expr = extractPublishModeExpr(sliceCompleteCall(read(files[fileKey]), label), label)
    const evaluate = new Function(
      'subtitleOptions',
      'normalizeRJSubtitlePublishMode',
      'return (' + expr + ')',
    )

    expect(evaluate({ value: { publishMode: 'flat' } }, normalize)).toBe('flat')
    expect(evaluate({ value: { publishMode: 'subdir' } }, normalize)).toBe('subdir')
    expect(() => evaluate({ value: {} }, normalize)).not.toThrow()
    expect(evaluate({ value: {} }, normalize)).toBe('subdir')
  })
})
describe('旧 localStorage（无 publishMode 字段）归一化回落 subdir，不抛错', () => {
  it('SubtitleImportWorkbench 读取 saved 时缺失字段回落 subdir', () => {
    const source = read(files.subtitleImport)
    const match = source.match(/publishMode:\s*(saved\?\.publishMode\s*===\s*'flat'\s*\?\s*'flat'\s*:\s*'subdir')/)
    expect(match, '必须存在基于 saved.publishMode 的回落表达式').toBeTruthy()
    const readMode = new Function('saved', 'return (' + match[1] + ')')

    expect(() => readMode({ namingStrategy: 'audio' })).not.toThrow()
    expect(readMode({ namingStrategy: 'audio' })).toBe('subdir')
    expect(readMode(undefined)).toBe('subdir')
    expect(readMode({ publishMode: 'flat' })).toBe('flat')
  })

  it('Library 归一化函数对缺失/非法值回落 subdir', () => {
    const source = read(files.library)
    const normalize = extractNormalize(source)

    expect(() => normalize(undefined)).not.toThrow()
    expect(normalize(undefined)).toBe('subdir')
    expect(normalize(null)).toBe('subdir')
    expect(normalize('')).toBe('subdir')
    expect(normalize('subdir')).toBe('subdir')
    expect(normalize('flat')).toBe('flat')
    expect(normalize('FLAT')).toBe('flat')

    const match = source.match(/publishMode:\s*(normalizeRJSubtitlePublishMode\(source\?\.publishMode\s*\?\?\s*source\?\.publish_mode\))/)
    expect(match, 'normalizeRJSubtitleOptions 必须用归一化函数读 publishMode').toBeTruthy()
    const fromSource = new Function('source', 'normalizeRJSubtitlePublishMode', 'return (' + match[1] + ')')
    expect(() => fromSource({ namingStrategy: 'audio' }, normalize)).not.toThrow()
    expect(fromSource({ namingStrategy: 'audio' }, normalize)).toBe('subdir')
    expect(fromSource({ publishMode: 'flat' }, normalize)).toBe('flat')
  })
})
describe('api/index.js completeManual 的 publish_mode 映射（真实请求体）', () => {
  it.each([
    [{ publishMode: 'flat' }, 'flat'],
    [{ publishMode: 'subdir' }, 'subdir'],
    [{}, 'subdir'],
    [{ publish_mode: 'flat' }, 'flat'],
  ])('payload %j → publish_mode=%s', async (payload, expected) => {
    apiClient.post = vi.fn().mockResolvedValue({ data: { ok: true } })

    await rjSubtitleApi.completeManual('task-42', payload)

    expect(apiClient.post).toHaveBeenCalledTimes(1)
    expect(apiClient.post).toHaveBeenLastCalledWith(
      '/rj-subtitle/task/task-42/manual-complete',
      expect.objectContaining({ publish_mode: expected }),
      { timeout: 10 * 60 * 1000 },
    )
    const sent = apiClient.post.mock.calls[0][1]
    expect(sent).toHaveProperty('publish_mode', expected)
    expect(sent).not.toHaveProperty('publishMode')
  })
})