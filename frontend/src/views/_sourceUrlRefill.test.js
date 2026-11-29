import { describe, expect, it } from 'vitest'
import {
  buildRefillDraft,
  downloadUrlIdentity,
  extractUrlPassCode,
  mergeUrlsIntoDraftText,
  normalizeRefillResponse,
  resolveSourceUrlRefillProvider,
  shouldHintPassCode,
} from './_sourceUrlRefill.js'

function draft(overrides = {}) {
  return {
    urlText: '',
    targetSubdir: '',
    outputFolderName: '',
    batchName: '',
    conflictPolicy: 'resume',
    ...overrides,
  }
}

describe('任务详情回填源链接', () => {
  it('空输入框回填后逐行写入原始链接', () => {
    const { draft: next, added } = buildRefillDraft(draft(), [
      'https://gofile.io/d/AbCd12',
      'https://mypikpak.com/s/share-xyz',
    ])

    expect(added).toBe(2)
    expect(next.urlText.split('\n')).toEqual([
      'https://gofile.io/d/AbCd12',
      'https://mypikpak.com/s/share-xyz',
    ])
  })

  it('已有草稿一律保留，新链接追加在后面', () => {
    const { draft: next, added } = buildRefillDraft(
      draft({ urlText: 'https://example.test/handwritten', batchName: '我的批次' }),
      ['https://gofile.io/d/AbCd12'],
    )

    expect(added).toBe(1)
    expect(next.urlText).toBe(
      'https://example.test/handwritten\nhttps://gofile.io/d/AbCd12',
    )
    // 其它字段不能被回填动过。
    expect(next.batchName).toBe('我的批次')
    expect(next.conflictPolicy).toBe('resume')
  })

  it('按提取码无关的规范身份去重，不重复追加同一条分享', () => {
    const { draft: next, added } = buildRefillDraft(
      draft({ urlText: 'https://pan.baidu.com/s/1abcDEF?pwd=9z8y' }),
      ['https://pan.baidu.com/s/1abcDEF'],
    )

    expect(added).toBe(0)
    expect(next.urlText).toBe('https://pan.baidu.com/s/1abcDEF?pwd=9z8y')
  })

  it('同一批链接内部重复也只保留一条', () => {
    const { urlText, added } = mergeUrlsIntoDraftText('', [
      'https://gofile.io/d/AbCd12',
      'https://gofile.io/d/AbCd12/',
      'https://gofile.io/d/AbCd12?pwd=x',
    ])

    expect(added).toBe(1)
    expect(urlText).toBe('https://gofile.io/d/AbCd12')
  })

  it('回填后旧预览缓存必须失效，要求用户重新预览', () => {
    const { draft: next } = buildRefillDraft(
      draft({ previewCache: { version: 5, items: [{ name: 'x.zip' }] } }),
      ['https://gofile.io/d/AbCd12'],
    )

    expect(next.previewCache).toBeNull()
  })

  it('全部链接已存在时不改动草稿也不清预览缓存', () => {
    const existing = draft({
      urlText: 'https://gofile.io/d/AbCd12',
      previewCache: { version: 5, items: [{ name: 'x.zip' }] },
    })
    const { draft: next, added } = buildRefillDraft(existing, ['https://gofile.io/d/AbCd12'])

    expect(added).toBe(0)
    expect(next.urlText).toBe(existing.urlText)
  })

  it('忽略空白行与非字符串输入', () => {
    const { urlText, added } = mergeUrlsIntoDraftText('', [
      '  ',
      null,
      undefined,
      'https://gofile.io/d/AbCd12',
    ])

    expect(added).toBe(1)
    expect(urlText).toBe('https://gofile.io/d/AbCd12')
  })
})

describe('回填通道判定', () => {
  it('HTTP 外链任务回填到外链面板', () => {
    expect(resolveSourceUrlRefillProvider({ task_domain: 'http_download' })).toBe('http')
    expect(resolveSourceUrlRefillProvider({ download_mode: 'gofile' })).toBe('')
    expect(resolveSourceUrlRefillProvider({ task_metadata: { download_mode: 'http' } })).toBe('http')
  })

  it('百度网盘任务回填到百度面板，不会串到外链面板', () => {
    expect(resolveSourceUrlRefillProvider({ task_domain: 'baidu_netdisk' })).toBe('baidu')
    expect(resolveSourceUrlRefillProvider({ task_metadata: { task_domain: 'baidu_netdisk' } })).toBe('baidu')
  })

  it('未知通道返回空串，由调用方提示而不是乱填', () => {
    expect(resolveSourceUrlRefillProvider({})).toBe('')
    expect(resolveSourceUrlRefillProvider({ task_domain: 'ai_title' })).toBe('')
  })
})

describe('来源身份归一', () => {
  it('去掉提取码等易变查询参数', () => {
    expect(downloadUrlIdentity('https://pan.baidu.com/s/1abc?pwd=9z8y'))
      .toBe('https://pan.baidu.com/s/1abc')
    expect(downloadUrlIdentity('https://drive.mypikpak.com/s/a?pass_code=abcd'))
      .toBe('https://drive.mypikpak.com/s/a')
  })

  it('末尾斜杠不产生新的身份', () => {
    expect(downloadUrlIdentity('https://gofile.io/d/AbCd12/'))
      .toBe(downloadUrlIdentity('https://gofile.io/d/AbCd12'))
  })

  it('非 URL 行退化为压缩空白后的文本', () => {
    expect(downloadUrlIdentity('  提取码  说明  ')).toBe('提取码 说明')
  })
})

// ---------------------------------------------------------------------------
// F1 回归：身份判定不能把"只有 query 不同"的两条分享当成同一条。
//
// 旧实现返回 origin+pathname、丢弃整个 query。百度分享入口
// (/share/init?surl=…) 与 Google Drive (/open?id=…) 都靠 query 区分分享，
// 于是不同分享被判同身份：空草稿同批回填只追加 1 条（丢一条），
// 草稿里已有的那条还会被"补码"改写（覆盖用户草稿）。
// ---------------------------------------------------------------------------
describe('来源身份必须保留区分分享的 query（F1 回归）', () => {
  it('百度 share/init 的 surl 不同 → 身份不同', () => {
    const a = 'https://pan.baidu.com/share/init?surl=AAA'
    const b = 'https://pan.baidu.com/share/init?surl=BBB'

    expect(downloadUrlIdentity(a)).not.toBe(downloadUrlIdentity(b))
    expect(downloadUrlIdentity(a)).toContain('surl=AAA')
    expect(downloadUrlIdentity(b)).toContain('surl=BBB')
  })

  it('Google Drive open?id 不同 → 身份不同', () => {
    expect(downloadUrlIdentity('https://drive.google.com/open?id=FILE_A'))
      .not.toBe(downloadUrlIdentity('https://drive.google.com/open?id=FILE_B'))
  })

  it('shareid / share_id / id 这类分享标识同样参与身份', () => {
    expect(downloadUrlIdentity('https://pan.baidu.com/s/init?shareid=111&uk=9'))
      .not.toBe(downloadUrlIdentity('https://pan.baidu.com/s/init?shareid=222&uk=9'))
    expect(downloadUrlIdentity('https://pan.baidu.com/s/init?share_id=111'))
      .not.toBe(downloadUrlIdentity('https://pan.baidu.com/s/init?share_id=222'))
    expect(downloadUrlIdentity('https://example.test/open?id=1'))
      .not.toBe(downloadUrlIdentity('https://example.test/open?id=2'))
  })

  it('同一条分享带不带提取码仍是同一个身份（原有正确行为不能回退）', () => {
    const bare = 'https://pan.baidu.com/s/1abcDEF'
    const withCode = 'https://pan.baidu.com/s/1abcDEF?pwd=9z8y'

    expect(downloadUrlIdentity(bare)).toBe(downloadUrlIdentity(withCode))

    for (const key of ['pwd', 'password', 'passcode', 'pass_code', 'code']) {
      expect(downloadUrlIdentity(`https://pan.baidu.com/s/1abcDEF?${key}=9z8y`))
        .toBe(downloadUrlIdentity(bare))
    }
  })

  it('提取码出现在 fragment 或不同参数顺序时仍算同一身份', () => {
    const bare = 'https://pan.baidu.com/share/init?surl=AAA&uk=9'
    expect(downloadUrlIdentity('https://pan.baidu.com/share/init?uk=9&surl=AAA'))
      .toBe(downloadUrlIdentity(bare))
    expect(downloadUrlIdentity('https://pan.baidu.com/share/init?surl=AAA&uk=9&pwd=9z8y'))
      .toBe(downloadUrlIdentity(bare))
    // fragment 里的纯提取码段要被折叠掉。
    expect(downloadUrlIdentity('https://pan.baidu.com/share/init?surl=AAA&uk=9#pwd=9z8y'))
      .toBe(downloadUrlIdentity(bare))
    // …但不是提取码的 fragment 属于分享本身，必须保留。
    expect(downloadUrlIdentity('https://pan.baidu.com/share/init?surl=AAA#pwd/reset'))
      .not.toBe(downloadUrlIdentity(bare))
  })

  it('草稿已有另一条分享时，回填新分享只追加、绝不替换原行', () => {
    const existingLine = 'https://pan.baidu.com/share/init?surl=AAA'
    const existing = draft({ urlText: existingLine })

    const { draft: next, added, upgraded } = buildRefillDraft(existing, [
      'https://pan.baidu.com/share/init?surl=BBB&pwd=2222',
    ])

    // 旧实现：added=0 / upgraded=1，整行被替换成 BBB → 丢了 AAA。
    expect(added).toBe(1)
    expect(upgraded).toBe(0)
    expect(next.urlText.split('\n')).toEqual([
      existingLine,
      'https://pan.baidu.com/share/init?surl=BBB&pwd=2222',
    ])
    expect(next.urlText).toContain('surl=AAA')
  })

  it('空草稿同批回填两条不同分享 → 两条都追加', () => {
    const { draft: next, added } = buildRefillDraft(draft(), [
      'https://pan.baidu.com/share/init?surl=AAA',
      'https://pan.baidu.com/share/init?surl=BBB&pwd=2222',
    ])

    // 旧实现：added=1，静默丢第二条。
    expect(added).toBe(2)
    expect(next.urlText.split('\n')).toHaveLength(2)
    expect(next.urlText).toContain('surl=AAA')
    expect(next.urlText).toContain('surl=BBB')
  })

  it('Google Drive 不同 id 同批回填不合并', () => {
    const { urlText, added } = mergeUrlsIntoDraftText('', [
      'https://drive.google.com/open?id=FILE_A',
      'https://drive.google.com/open?id=FILE_B',
    ])

    expect(added).toBe(2)
    expect(urlText.split('\n')).toEqual([
      'https://drive.google.com/open?id=FILE_A',
      'https://drive.google.com/open?id=FILE_B',
    ])
  })

  it('不同分享的补码互不串台：只给真正同一分享补码', () => {
    // 草稿里是 AAA（純链接无码），回填 BBB 带码。
    // BBB 是另一条分享，必须新增而不是把 AAA 改写成 BBB。
    const { draft: next, added, upgraded } = buildRefillDraft(
      draft({ urlText: 'https://pan.baidu.com/share/init?surl=AAA' }),
      ['https://pan.baidu.com/share/init?surl=BBB&pwd=2222'],
    )

    expect(upgraded).toBe(0)
    expect(added).toBe(1)
    expect(next.urlText).toContain('surl=AAA')
    expect(next.urlText.split('\n')[0]).toBe('https://pan.baidu.com/share/init?surl=AAA')
  })

  it('isBareUrlLine 依赖同函数：另一条分享的行不会被当成同一行去补码', () => {
    // AAA 带人话标注（非純链接行），回填同一条分享带码 → 不动（既有正确行为）。
    const annotated = 'https://pan.baidu.com/share/init?surl=AAA 提取码: 1111'
    const { draft: next, upgraded } = buildRefillDraft(
      draft({ urlText: annotated }),
      ['https://pan.baidu.com/share/init?surl=AAA&pwd=1111'],
    )
    expect(upgraded).toBe(0)
    expect(next.urlText).toBe(annotated)

    // 而另一条分享带码的行必须被当成新行追加，不能借"补码"改写上面那行。
    const { draft: next2, added, upgraded: up2 } = buildRefillDraft(
      draft({ urlText: annotated }),
      ['https://pan.baidu.com/share/init?surl=BBB&pwd=2222'],
    )
    expect(up2).toBe(0)
    expect(added).toBe(1)
    expect(next2.urlText.split('\n')[0]).toBe(annotated)
    expect(next2.urlText).toContain('surl=BBB')
  })
})


describe('百度提取码回填（展示脱敏 vs 回填可用）', () => {
  it('回填把带码的链接原样写进草稿（三种输入写法由后端统一成这一形态）', () => {
    // A（URL 内 pwd）/ B（下一行提取码）/ C（链接+提取码同行）在后端
    // _baidu_netdisk_urls_from_payload 里都会规范化成 ?pwd= 形态，
    // 前端只需要保证这个形态不被自己改坏。
    const variants = [
      'https://pan.baidu.com/s/1abcDEF?pwd=9z8y',
      'https://pan.baidu.com/share/init?surl=AbC123&pwd=9z8y',
      'https://pan.baidu.com/s/1abcDEF?pwd=9z8y&surl=AbC123',
    ]
    for (const url of variants) {
      const { draft: next, added } = buildRefillDraft(draft(), [url])
      expect(added).toBe(1)
      expect(next.urlText).toBe(url)
      expect(next.urlText).toContain('9z8y')
    }
  })

  it('草稿里人话标注的行不被改写（那条行本身已能被后端解析出提取码）', () => {
    // 用户可能自己把「链接 提取码: x」粘进来。这种行按身份已存在，
    // 但它是人话标注而不是純链接，回填绝不能把它改写成 ?pwd= 形态；
    // 而且后端 netdisk_link_parser 本来就能从这种写法里解析出码，
    // 所以「什么都不做」就是正确结果。
    const annotated = 'https://pan.baidu.com/s/1abcDEF 提取码: 9z8y'
    const existing = draft({ urlText: annotated })

    const { draft: next, added, upgraded } = buildRefillDraft(existing, [
      'https://pan.baidu.com/s/1abcDEF?pwd=9z8y',
    ])

    expect(added).toBe(0)
    expect(upgraded).toBe(0)
    expect(next.urlText).toBe(annotated)
  })

  it('草稿里同一条分享没码时，回填只补码、不覆盖其它内容', () => {
    const existing = draft({
      urlText: 'https://pan.baidu.com/s/1abcDEF\nhttps://example.test/handwritten',
      batchName: '我的批次',
      previewCache: { version: 7, items: [{ name: 'x.zip' }] },
    })

    const { draft: next, added, upgraded } = buildRefillDraft(existing, [
      'https://pan.baidu.com/s/1abcDEF?pwd=9z8y',
    ])

    expect(added).toBe(0)
    expect(upgraded).toBe(1)
    // 只换掉那一行，另一行与其它字段都没被动过。
    expect(next.urlText.split('\n')).toEqual([
      'https://pan.baidu.com/s/1abcDEF?pwd=9z8y',
      'https://example.test/handwritten',
    ])
    expect(next.batchName).toBe('我的批次')
    // 补码也算输入变了，旧预览必须失效。
    expect(next.previewCache).toBeNull()
  })

  it('草稿里已经有码时不改写用户自己填的码', () => {
    const previewCache = { version: 7, items: [{ name: 'x.zip' }] }
    const existing = draft({ urlText: 'https://pan.baidu.com/s/1abcDEF?pwd=myown', previewCache })

    const { draft: next, added, upgraded } = buildRefillDraft(existing, [
      'https://pan.baidu.com/s/1abcDEF?pwd=9z8y',
    ])

    expect(added).toBe(0)
    expect(upgraded).toBe(0)
    expect(next.urlText).toBe('https://pan.baidu.com/s/1abcDEF?pwd=myown')
    // 没有任何变化时必须原样返回，不能顺手把已有预览缓存清掉。
    expect(next.previewCache).toEqual(previewCache)
  })

  it('回填行没码时不会把草稿里已有的码抹掉', () => {
    const existing = draft({ urlText: 'https://pan.baidu.com/s/1abcDEF?pwd=9z8y' })

    const { draft: next, added, upgraded } = buildRefillDraft(existing, [
      'https://pan.baidu.com/s/1abcDEF',
    ])

    expect(added).toBe(0)
    expect(upgraded).toBe(0)
    expect(next.urlText).toBe('https://pan.baidu.com/s/1abcDEF?pwd=9z8y')
  })

  it('补码与新增同时发生时都落地，且仍然只追加不覆盖', () => {
    const existing = draft({ urlText: 'https://pan.baidu.com/s/1abcDEF' })

    const { draft: next, added, upgraded } = buildRefillDraft(existing, [
      'https://pan.baidu.com/s/1abcDEF?pwd=9z8y',
      'https://pan.baidu.com/s/2second?pwd=abcd',
    ])

    expect(added).toBe(1)
    expect(upgraded).toBe(1)
    expect(next.urlText.split('\n')).toEqual([
      'https://pan.baidu.com/s/1abcDEF?pwd=9z8y',
      'https://pan.baidu.com/s/2second?pwd=abcd',
    ])
  })

  it('行内已有码时按身份去重，不会重复追加同一条分享', () => {
    const { added, upgraded } = buildRefillDraft(
      draft({ urlText: 'https://pan.baidu.com/s/1abcDEF?pwd=9z8y' }),
      ['https://pan.baidu.com/s/1abcDEF?pwd=9z8y'],
    )

    expect(added).toBe(0)
    expect(upgraded).toBe(0)
  })
})

describe('extractUrlPassCode', () => {
  it('识别 query 与 fragment 两种写法', () => {
    expect(extractUrlPassCode('https://pan.baidu.com/s/1abc?pwd=9z8y')).toBe('9z8y')
    expect(extractUrlPassCode('https://pan.baidu.com/s/1abc?pass_code=abcd')).toBe('abcd')
    expect(extractUrlPassCode('https://pan.baidu.com/s/1abc#pwd=9z8y')).toBe('9z8y')
  })

  it('没有码或不是链接时返回空串', () => {
    expect(extractUrlPassCode('https://pan.baidu.com/s/1abc')).toBe('')
    expect(extractUrlPassCode('提取码说明')).toBe('')
    expect(extractUrlPassCode('')).toBe('')
    expect(extractUrlPassCode(null)).toBe('')
  })

  it('不把 token 等其它参数当成码', () => {
    expect(extractUrlPassCode('https://pan.baidu.com/s/1abc?token=SECRET')).toBe('')
  })
})

describe('normalizeRefillResponse', () => {
  it('只放行字符串数组，脏数据一律丢弃', () => {
    const result = normalizeRefillResponse({
      urls: ['https://pan.baidu.com/s/1abc?pwd=9z8y', '', null, 42, '  '],
      display_urls: ['https://pan.baidu.com/s/1abc'],
      has_pass_code: true,
      message: ' 已准备 1 条源链接 ',
    })

    expect(result.urls).toEqual(['https://pan.baidu.com/s/1abc?pwd=9z8y', '42'])
    expect(result.displayUrls).toEqual(['https://pan.baidu.com/s/1abc'])
    expect(result.hasPassCode).toBe(true)
    expect(result.message).toBe('已准备 1 条源链接')
  })

  it('响应缺字段时给出安全默认值', () => {
    expect(normalizeRefillResponse(null)).toEqual({
      urls: [],
      displayUrls: [],
      hasPassCode: false,
      message: '',
    })
  })
})

describe('shouldHintPassCode', () => {
  it('只有百度通道且确有链接时才提示确认提取码', () => {
    expect(shouldHintPassCode('baidu', ['https://pan.baidu.com/s/1abc'])).toBe(true)
    expect(shouldHintPassCode('baidu', [])).toBe(false)
  })

  it('外链通道不提示，避免噪音', () => {
    expect(shouldHintPassCode('http', ['https://gofile.io/d/AbCd12'])).toBe(false)
    expect(shouldHintPassCode('', ['https://pan.baidu.com/s/1abc'])).toBe(false)
  })
})
