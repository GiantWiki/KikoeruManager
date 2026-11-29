// 任务详情「重新填入下载输入框」的纯逻辑。
//
// 抽成独立模块而不是塞在 ASMRSync.vue 里，是为了让它能被 vitest 直接覆盖：
// 回填涉及"不覆盖已有草稿""按规范链接去重""旧预览失效"三条硬约束，
// 这些约束一旦回退，用户就会丢草稿或把重复任务又排一遍队。

// 分享链接的身份判定要忽略提取码：同一条分享带不带 pwd 都是同一个来源。
//
// 但**只**能剔除提取码类键。其余 query（surl / shareid / share_id / id …）
// 恰恰是区分不同分享的部分：百度分享入口是 /share/init?surl=xxx，
// Google Drive 是 /open?id=xxx，路径完全相同、只有 query 不同。
// 早先的实现把整个 query 丢掉，这两类链接的不同分享身份会撞在一起，
// 回填时被当成"已存在"去重甚至被替换，等于静默丢掉用户的分享。
const DOWNLOAD_URL_PASS_CODE_KEYS = ['pwd', 'password', 'passcode', 'pass_code', 'code']
const DOWNLOAD_URL_PASS_CODE_KEY_SET = new Set(DOWNLOAD_URL_PASS_CODE_KEYS)

function isPassCodeKey(key) {
  return DOWNLOAD_URL_PASS_CODE_KEY_SET.has(String(key || '').trim().toLowerCase())
}

/**
 * 规范化 query：剔除提取码类键，其余按 (key, value) 排序后重新序列化。
 *
 * 排序是为了让 `?surl=A&pwd=1` 与 `?pwd=1&surl=A`、`?a=1&b=2` 与 `?b=2&a=1`
 * 得到同一个身份——同一分享的不同粘贴顺序不该被当成两次回填。
 */
function normalizeIdentitySearch(parsed) {
  const pairs = []
  parsed.searchParams.forEach((value, key) => {
    if (isPassCodeKey(key)) return
    pairs.push([key, value])
  })
  if (!pairs.length) return ''
  pairs.sort((left, right) => {
    if (left[0] !== right[0]) return left[0] < right[0] ? -1 : 1
    if (left[1] === right[1]) return 0
    return left[1] < right[1] ? -1 : 1
  })
  const params = new URLSearchParams()
  pairs.forEach(([key, value]) => params.append(key, value))
  return params.toString()
}

/**
 * 规范化 fragment：只去掉其中的提取码段（`#pwd=9z8y`），不整体丢弃。
 *
 * 锚点 / 前端路由片段本身可能是分享的一部分（不同片段可能是不同分享），
 * 所以保留；但 `#pwd=xxx` 这种纯提取码片段必须折叠掉，否则
 * 「同一分享带码」会被判成另一条链接，补码逻辑失效、还会重复追加一行。
 */
function normalizeIdentityHash(parsed) {
  const raw = String(parsed.hash || '').replace(/^#/, '')
  if (!raw) return ''
  const kept = raw
    .split('&')
    .filter(part => {
      const index = part.indexOf('=')
      if (index <= 0) return true
      // 只有「key=value」形态且 key 是提取码键时才剔除；
      // `/pwd/reset` 这类没有 '=' 的路由片段必须保留。
      return !isPassCodeKey(part.slice(0, index))
    })
    .join('&')
  return kept
}

// 提取码正则与后端 _refill_source_urls_contain_pass_code 保持一致的口径。
const URL_PASS_CODE_RE = /[?&#](?:pwd|password|passcode|pass_code|code)=([^&#]*)/i

const REFILL_PROVIDER_BY_DOMAIN = {
  http: 'http',
  http_download: 'http',
  baidu: 'baidu',
  baidu_netdisk: 'baidu',
}

/**
 * 从一行输入里取出提取码。没有返回空串。
 * 用于判断「已有草稿行是否已经带码」，不参与身份判定。
 */
export function extractUrlPassCode(line) {
  const text = String(line || '')
  if (!text) return ''
  const queryMatch = text.match(URL_PASS_CODE_RE)
  if (queryMatch) {
    try {
      return decodeURIComponent(queryMatch[1] || '').trim()
    } catch (_) {
      return String(queryMatch[1] || '').trim()
    }
  }
  const fragmentMatch = text.match(/#[^#]*?(?:pwd|password|passcode|pass_code|code)=([^&#]*)/i)
  if (fragmentMatch) {
    try {
      return decodeURIComponent(fragmentMatch[1] || '').trim()
    } catch (_) {
      return String(fragmentMatch[1] || '').trim()
    }
  }
  return ''
}

/**
 * 把一行输入归一成"来源身份"：剔除提取码，其余 origin / path / query / fragment 全保留。
 * 非 URL 行退化为压缩空白后的原文，避免把普通文本行整段吞掉。
 *
 * 关键点：**query 不能整段丢弃**。不同分享常常只有 query 不同——
 * `https://pan.baidu.com/share/init?surl=AAA` 与 `?surl=BBB` 路径完全一样，
 * `https://drive.google.com/open?id=FILE_A` 与 `FILE_B` 同理。
 * 丢掉 query 会让两条不同分享得到同一个身份，回填时被当成"已存在"：
 * 轻则静默少追加一条，重则把用户草稿里的那条替换掉（覆盖草稿）。
 */
export function downloadUrlIdentity(line) {
  const text = String(line || '').trim()
  if (!text) return ''
  const match = text.match(/https?:\/\/[^\s<>"'|｜]+/i)
  if (!match) return text.replace(/\s+/g, ' ')
  try {
    const parsed = new URL(match[0])
    const origin = parsed.origin
    // 个别畸形 URL 在旧浏览器里 origin 会退化成 "null"，此时保留原始 host。
    const base = origin && origin !== 'null'
      ? origin
      : `${parsed.protocol}//${parsed.host}`
    // 末尾斜杠在拼接 query / fragment 之前折叠，否则带 #片段 的链接会漏掉这一步。
    const path = parsed.pathname.replace(/\/+$/, '')
    const search = normalizeIdentitySearch(parsed)
    const hash = normalizeIdentityHash(parsed)
    return `${base}${path}${search ? `?${search}` : ''}${hash ? `#${hash}` : ''}`
  } catch (_) {
    return match[0]
  }
}

/**
 * 判断一行草稿是不是「純链接」——整行除链接外没有别的内容。
 *
 * 只对这一种行做补码：用户手写的「链接 提取码: x」之类人话标注必须原样保留，
 * 不能被回填改写成别的东西（那是覆盖用户的输入，不是补信息）。
 */
function isBareUrlLine(line, identity) {
  const raw = String(line || '').trim()
  if (!raw || !identity) return false
  const match = raw.match(/^https?:\/\/[^\s<>"'|｜]+$/i)
  if (!match) return false
  return downloadUrlIdentity(match[0]) === identity
}

/**
 * 把 urls 合并进现有 urlText：保留原文，只在末尾追加"身份未出现过"的行。
 *
 * 返回 `{ urlText, added, upgraded, previousCount }`。
 * `added === 0 && upgraded === 0` 表示这些链接已经全在输入框里，调用方应给出
 * "已存在"提示而不是假装成功。
 *
 * `upgraded` 处理的是「身份相同但草稿行缺提取码」这一种情况：回填拿到的链接
 * 带着用户自己的分享提取码，而草稿里同一分享没写码时，旧实现会按身份去重直接
 * 跳过，结果用户点了回填、预览仍然失败，必须手工补码。这里只补码——
 * 绝不覆盖已存在的码、不改变行序、不动其它行、也不碰带人话标注的行，
 * 算作"追加信息"而不是覆盖草稿。
 */
export function mergeUrlsIntoDraftText(currentText, urls) {
  const text = String(currentText || '')
  const lines = text.split(/\r?\n/)
  const seen = new Set(
    lines
      .map(downloadUrlIdentity)
      .filter(Boolean),
  )
  const identities = lines.map(item => downloadUrlIdentity(item))
  const previousCount = lines
    .map(item => item.trim())
    .filter(Boolean).length

  const additions = []
  const upgrades = new Map()
  for (const raw of Array.isArray(urls) ? urls : []) {
    const line = String(raw || '').trim()
    if (!line) continue
    const identity = downloadUrlIdentity(line)
    if (!identity) continue
    const passCode = extractUrlPassCode(line)
    if (seen.has(identity)) {
      // 身份已存在：只有当草稿行是純链接、没码，且回填行有码时才补这一处。
      if (!passCode) continue
      const index = identities.findIndex(
        (item, position) => item === identity && isBareUrlLine(lines[position], item),
      )
      if (index < 0) continue
      if (extractUrlPassCode(lines[index])) continue
      if (upgrades.has(index)) continue
      upgrades.set(index, line)
      continue
    }
    seen.add(identity)
    additions.push(line)
  }

  const upgradedLines = upgrades.size
    ? lines.map((item, index) => (upgrades.has(index) ? upgrades.get(index) : item))
    : lines
  const upgraded = upgrades.size

  if (!additions.length) {
    if (!upgraded) {
      return { urlText: text, added: 0, upgraded: 0, previousCount }
    }
    return {
      urlText: upgradedLines.join('\n'),
      added: 0,
      upgraded,
      previousCount,
    }
  }

  const head = upgradedLines.join('\n').trim()
  const merged = [head, ...additions].filter(Boolean).join('\n')
  return { urlText: merged, added: additions.length, upgraded, previousCount }
}

/**
 * 校验后端回填端点的响应，只放行字符串数组。
 *
 * 后端可能返回 urls / display_urls；任何非字符串项直接丢弃，
 * 避免脏数据被当成链接塞进草稿。
 */
export function normalizeRefillResponse(payload) {
  const pick = value => (Array.isArray(value)
    ? value.map(item => String(item || '').trim()).filter(Boolean)
    : [])
  const urls = pick(payload?.urls)
  return {
    urls,
    displayUrls: pick(payload?.display_urls),
    hasPassCode: Boolean(payload?.has_pass_code),
    message: String(payload?.message || '').trim(),
  }
}

/**
 * 判断通道是否可能有提取码需要提示用户确认。
 * 只有百度分享需要：外链 / 其它平台的链接本来就不带分享口令。
 */
export function shouldHintPassCode(provider, urls) {
  if (provider !== 'baidu') return false
  return (Array.isArray(urls) ? urls : []).length > 0
}

/**
 * 判断任务属于哪个下载输入面板。返回 'http' / 'baidu'，未知返回 ''。
 * 未知通道一律不回填：宁可提示，也不要把百度链接塞进外链面板。
 */
export function resolveSourceUrlRefillProvider(task) {
  const raw = String(
    task?.task_domain
    || task?.task_metadata?.task_domain
    || task?.download_mode
    || task?.task_metadata?.download_mode
    || '',
  ).trim()
  return REFILL_PROVIDER_BY_DOMAIN[raw] || ''
}

/**
 * 组装一次回填的结果，供视图层直接落到 draft 上。
 *
 * `previewCache` 始终置空：输入变了以后旧预览的文件选择/展开状态已经不可信，
 * 必须让用户重新预览才能开始下载。补提取码（upgraded）也算输入变了。
 */
export function buildRefillDraft(currentDraft, urls) {
  const draft = {
    urlText: String(currentDraft?.urlText || ''),
    targetSubdir: String(currentDraft?.targetSubdir || ''),
    outputFolderName: String(currentDraft?.outputFolderName || ''),
    batchName: String(currentDraft?.batchName || ''),
    conflictPolicy: String(currentDraft?.conflictPolicy || 'resume'),
    // 保留草稿原有字段（含 previewCache / 渠道标记等）：内部重建时只挑几个字段，
    // 会在「无变化」分支把用户的预览缓存丢掉，视图层再把它写回 draft 就静默丢状态。
    ...(currentDraft || {}),
  }
  const { urlText, added, upgraded } = mergeUrlsIntoDraftText(draft.urlText, urls)
  if (!added && !upgraded) {
    return { draft, added: 0, upgraded: 0 }
  }
  return {
    draft: { ...draft, urlText, previewCache: null },
    added,
    upgraded,
  }
}
