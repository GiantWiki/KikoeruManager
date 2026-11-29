import json
import re

from app.api import routes
from app.core.task_engine import Task, TaskType

def test_http_download_input_pairs_pikpak_password_on_next_line():
    assert routes._http_download_urls_from_payload([
        "https://mypikpak.com/s/share-a",
        "提取码：A1b2",
        "https://example.com/file.zip",
    ]) == [
        "https://mypikpak.com/s/share-a?pwd=A1b2",
        "https://example.com/file.zip",
    ]


def test_http_download_input_pairs_multiline_pikpak_share_text():
    assert routes._http_download_urls_from_payload([
        "https://drive.mypikpak.com/s/share-b\n访问码: 9z8y",
    ]) == ["https://drive.mypikpak.com/s/share-b?pwd=9z8y"]

def test_http_download_input_does_not_duplicate_pikpak_url_with_code():
    assert routes._http_download_urls_from_payload([
        "分享给你：https://mypikpak.com/s/share-b 访问码: 9z8y",
    ]) == ["https://mypikpak.com/s/share-b?pwd=9z8y"]


def test_http_download_input_pikpak_fragment_code_single_url():
    assert routes._http_download_urls_from_payload([
        "https://mypikpak.com/s/share-b#提取码:9z8y",
    ]) == ["https://mypikpak.com/s/share-b?pwd=9z8y"]


def test_http_download_status_exposes_stable_domain_for_gofile():
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="",
        metadata={
            "task_domain": "http_download",
            "task_kind": TaskType.HTTP_DOWNLOAD.value,
            "download_mode": "gofile",
            "selected_items": [],
        },
    )
    task.fail("没有通过校验的下载项")

    payload = routes._serialize_http_download_task(task)

    assert payload["download_mode"] == "gofile"
    assert payload["task_domain"] == "http_download"
    assert payload["task_kind"] == TaskType.HTTP_DOWNLOAD.value
    assert payload["task_metadata"]["task_domain"] == "http_download"


def test_source_urls_keep_original_share_links():
    """详情必须能回填用户当初粘贴的分享入口。"""
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="gofile.io",
        metadata={
            "task_domain": "http_download",
            "download_mode": "gofile",
            "urls": [
                "https://gofile.io/d/AbCd12",
                "https://mypikpak.com/s/share-xyz",
            ],
        },
    )

    payload = routes._serialize_http_download_task(task)

    assert payload["source_urls"] == [
        "https://gofile.io/d/AbCd12",
        "https://mypikpak.com/s/share-xyz",
    ]


def test_source_urls_strip_pass_codes_and_tokens():
    """白名单字段不暴露提取码 / token / 签名参数。"""
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="pan.baidu.com",
        metadata={
            "task_domain": "baidu_netdisk",
            "download_mode": "baidu_netdisk",
            "urls": [
                "https://pan.baidu.com/s/1abcDEF?pwd=9z8y",
                "https://drive.google.com/file/d/FILEID/view?usp=sharing&token=SECRET",
            ],
        },
    )

    payload = routes._serialize_http_download_task(task)
    joined = " ".join(payload["source_urls"])

    assert "9z8y" not in joined
    assert "SECRET" not in joined
    assert payload["source_urls"][0].startswith("https://pan.baidu.com/s/1abcDEF")


def test_source_urls_never_expose_resolved_signed_links():
    """解析后的签名直链只存在于 resolved_urls，绝不能进入详情白名单字段。"""
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="gofile.io",
        metadata={
            "task_domain": "http_download",
            "download_mode": "gofile",
            "urls": ["https://gofile.io/d/AbCd12"],
            "resolved_urls": ["https://cdn.gofile.io/download/SIGNED-TOKEN/file.zip?expires=1&sig=abc"],
            "download_files": [
                {"name": "file.zip", "url": "https://cdn.gofile.io/download/SIGNED-TOKEN/file.zip"},
            ],
        },
    )

    payload = routes._serialize_http_download_task(task)

    assert payload["source_urls"] == ["https://gofile.io/d/AbCd12"]
    assert "SIGNED-TOKEN" not in json.dumps(payload["source_urls"], ensure_ascii=False)
    assert "SIGNED-TOKEN" not in " ".join(payload["source_urls"])


def test_source_urls_dedupe_and_bound_item_count():
    """重复链接去重，并把超长批量输入限制在可回填规模内。"""
    urls = [f"https://example.test/share/{index}" for index in range(40)]
    urls.append("https://example.test/share/0/")

    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="",
        metadata={
            "task_domain": "http_download",
            "download_mode": "http",
            "urls": urls,
        },
    )

    payload = routes._serialize_http_download_task(task)

    assert len(payload["source_urls"]) == routes._SOURCE_URLS_MAX_ITEMS
    assert payload["source_urls"][0] == "https://example.test/share/0"


def test_source_urls_empty_without_original_urls():
    """没有原始 urls 时字段是空列表，不能回退到任何解析结果。"""
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="",
        metadata={
            "task_domain": "http_download",
            "download_mode": "http",
            "resolved_urls": ["https://cdn.example.test/signed/file.zip?token=SECRET"],
        },
    )

    payload = routes._serialize_http_download_task(task)

    assert payload["source_urls"] == []


def test_build_source_urls_masks_embedded_credentials():
    """URL 里内嵌的账号密码必须被抹掉，避免随详情泄漏。"""
    urls = routes._build_source_urls({
        "urls": ["https://user:secretpass@example.test/file.zip"],
    })

    assert len(urls) == 1
    assert "secretpass" not in urls[0]
    assert "user:" not in urls[0]


def test_pending_task_exposes_lane_and_queue_reason():
    """等待中的任务必须把 t3 的通道与排队原因透出到详情。

    这两项落在 task_metadata 白名单里：不加进去，前端即使有展示逻辑也拿不到值，
    用户只能看到笼统的「等待中」。
    """
    task = Task(
        task_type=TaskType.BAIDU_NETDISK_DOWNLOAD,
        source_path="pan.baidu.com",
        metadata={
            "task_domain": "baidu_netdisk",
            "download_mode": "baidu_netdisk",
            "urls": ["https://pan.baidu.com/s/1abcDEF"],
            "lane": "baidu_netdisk",
            "queue_reason": {
                "code": "lane_capacity",
                "lane": "baidu_netdisk",
                "running": 1,
                "limit": 1,
                "message": "百度网盘下载任务通道已满，等待空闲槽位（1/1）",
            },
        },
        status="pending",
    )

    payload = routes._serialize_http_download_task(task)

    assert payload["task_metadata"]["lane"] == "baidu_netdisk"
    assert payload["task_metadata"]["queue_reason"]["code"] == "lane_capacity"
    assert payload["task_metadata"]["queue_reason"]["lane"] == "baidu_netdisk"
    assert "通道已满" in payload["task_metadata"]["queue_reason"]["message"]


def test_queue_reason_absent_for_running_task():
    """正常跑起来的任务不应带排队原因，避免前端误显示排队态。"""
    task = Task(
        task_type=TaskType.HTTP_DOWNLOAD,
        source_path="gofile.io",
        metadata={
            "task_domain": "http_download",
            "download_mode": "gofile",
            "urls": ["https://gofile.io/d/AbCd12"],
        },
        status="processing",
    )

    payload = routes._serialize_http_download_task(task)

    assert payload["task_metadata"].get("queue_reason") is None


# ---------------------------------------------------------------------------
# 百度分享提取码：区分「展示脱敏」与「回填可用」。
#
# t5 实证：三处百度输入写法（URL 内 pwd / 下一行提取码 / 链接+提取码:x）
# 规范化后都变成 ?pwd=9z8y 进 metadata["urls"]，而 t4 的展示路径把 pwd
# 一并剥离，任务详情「重新填入下载输入框」拿到的链接没有码，
# 重新预览必然 false。下面按「展示必须脱敏、回填必须可用」两侧同时固定。
# ---------------------------------------------------------------------------

_BAIDU_INPUT_VARIANTS = {
    "url_query": ["https://pan.baidu.com/s/1abcDEF?pwd=9z8y"],
    "next_line": ["https://pan.baidu.com/s/1abcDEF", "提取码: 9z8y"],
    "same_line": ["链接: https://pan.baidu.com/s/1abcDEF 提取码: 9z8y"],
    "share_init": ["https://pan.baidu.com/share/init?surl=AbC123&pwd=9z8y"],
}


def _baidu_refill_round_trip(urls: list) -> list:
    """把回填结果再走一遍真实输入解析，验证「能再次预览」这件事本身。"""
    from app.core.netdisk_link_parser import extract_share_inputs

    return extract_share_inputs("\n".join(urls), platform="baidu")


def test_baidu_three_input_forms_normalize_to_same_pwd():
    """三种写法规范化后都必须带上提取码，否则后面的回填测试就没有意义。"""
    for name, payload in _BAIDU_INPUT_VARIANTS.items():
        normalized = routes._baidu_netdisk_urls_from_payload(payload)
        assert len(normalized) == 1, f"{name}: {normalized}"
        assert "9z8y" in normalized[0], f"{name}: {normalized}"


def test_display_source_urls_still_strip_baidu_pass_code():
    """展示路径的既有契约不能松动：提取码仍必须被剥离。"""
    for name, payload in _BAIDU_INPUT_VARIANTS.items():
        normalized = routes._baidu_netdisk_urls_from_payload(payload)
        display = routes._build_source_urls({"urls": normalized})
        assert display, f"{name}: 展示字段不该为空"
        assert all("9z8y" not in item for item in display), f"{name}: {display}"


def test_refill_source_urls_keep_baidu_pass_code_for_all_three_forms():
    """回填路径必须保留提取码，且解析后能重新拿到同一个分享与同一个码。"""
    for name, payload in _BAIDU_INPUT_VARIANTS.items():
        normalized = routes._baidu_netdisk_urls_from_payload(payload)
        refill = routes._build_refill_source_urls({"urls": normalized})
        assert len(refill) == 1, f"{name}: {refill}"
        assert "9z8y" in refill[0], f"{name}: 回填丢了提取码 -> {refill}"

        shares = _baidu_refill_round_trip(refill)
        assert len(shares) == 1, f"{name}: {shares}"
        assert shares[0]["pass_code"] == "9z8y", f"{name}: {shares}"
        assert shares[0]["platform"] == "baidu", f"{name}: {shares}"


def test_refill_source_urls_still_strip_real_secrets_on_baidu():
    """回填放宽的只有用户自己的提取码；token / sign / randsk 等仍必须剥离。"""
    refill = routes._build_refill_source_urls({
        "urls": [
            "https://pan.baidu.com/s/1abcDEF?pwd=9z8y&token=SECRETTOKEN"
            "&sign=SIGVALUE&randsk=RANDSKVALUE&bdstoken=BDTOKEN"
            "&secret=MYSECRET&cookie=CKVAL&session=SESSVAL&ticket=TICKETVAL"
            "&access_token=ACCESSTOKEN&refresh_token=REFRESHTOKEN&auth=AUTHVAL"
            "&key=KEYVAL&expires=1234567890&signature=SIGNATUREVAL",
        ],
    })

    assert len(refill) == 1
    joined = refill[0]
    assert "9z8y" in joined
    for leaked in (
        "SECRETTOKEN", "SIGVALUE", "RANDSKVALUE", "BDTOKEN", "MYSECRET",
        "CKVAL", "SESSVAL", "TICKETVAL", "ACCESSTOKEN", "REFRESHTOKEN",
        "AUTHVAL", "KEYVAL", "1234567890", "SIGNATUREVAL",
    ):
        assert leaked not in joined, f"{leaked} 泄漏到回填字段: {joined}"


def test_refill_source_urls_strip_embedded_credentials_on_baidu():
    """URL 内嵌账号密码在回填路径同样不能带出去。"""
    refill = routes._build_refill_source_urls({
        "urls": ["https://user:secretpass@pan.baidu.com/s/1abcDEF?pwd=9z8y"],
    })

    assert len(refill) == 1
    assert "secretpass" not in refill[0]
    assert "user:" not in refill[0]
    assert "9z8y" in refill[0]


def test_refill_source_urls_never_read_resolved_signed_links():
    """回填字段同样只读 metadata["urls"]，绝不回退到 resolved_urls。"""
    refill = routes._build_refill_source_urls({
        "urls": ["https://pan.baidu.com/s/1abcDEF?pwd=9z8y"],
        "resolved_urls": [
            "https://cdn.baidu.example/download/SIGNED-TOKEN/file.zip?expires=1&sig=abc",
        ],
    })

    assert refill == ["https://pan.baidu.com/s/1abcDEF?pwd=9z8y"]
    assert all("SIGNED-TOKEN" not in item for item in refill)


def test_refill_source_urls_unchanged_for_non_baidu_platforms():
    """非百度平台行为不变：与展示路径完全一致，绝不因为本次改动放宽。"""
    non_baidu = [
        "https://gofile.io/d/AbCd12?token=SECRET&pwd=9z8y",
        "https://mypikpak.com/s/share-xyz?pwd=A1b2&sign=SIG",
        "https://drive.google.com/file/d/FILEID/view?usp=sharing&token=SECRET",
        "https://1drv.ms/u/s!AbCd?pwd=9z8y&auth=AUTHVAL",
        "https://transfer.it/t/abc123?pwd=9z8y",
        # 伪造后缀：不是真的百度域名，不能放宽
        "https://pan.baidu.com.evil.test/s/1abc?pwd=9z8y",
    ]
    metadata = {"urls": non_baidu}

    assert routes._build_refill_source_urls(metadata) == routes._build_source_urls(metadata)

    joined = " ".join(routes._build_refill_source_urls(metadata))
    for leaked in ("9z8y", "A1b2", "SECRET", "SIG", "AUTHVAL"):
        assert leaked not in joined, f"{leaked} 在非百度平台回填里泄漏: {joined}"


def test_refill_source_urls_dedupe_and_bound_keep_contract():
    """回填字段沿用既有的 20 条 / 2048 字符上限与去重口径。"""
    urls = [f"https://pan.baidu.com/s/share{index}?pwd=9z8y" for index in range(40)]
    urls.append("https://pan.baidu.com/s/share0?pwd=9z8y")

    refill = routes._build_refill_source_urls({"urls": urls})

    assert len(refill) == routes._SOURCE_URLS_MAX_ITEMS
    assert refill[0] == "https://pan.baidu.com/s/share0?pwd=9z8y"
    assert len(set(item.rstrip("/") for item in refill)) == len(refill)


def test_refill_source_urls_empty_without_original_urls():
    """没有原始 urls 时回填字段是空列表，不能伪造出任何签名直链。"""
    refill = routes._build_refill_source_urls({
        "resolved_urls": ["https://cdn.example.test/signed/file.zip?token=SECRET"],
    })

    assert refill == []


def test_refill_source_urls_contain_pass_code_flag():
    """前端要靠这个布尔值决定是否提示「请手工补提取码」。"""
    with_code = routes._build_refill_source_urls({
        "urls": ["https://pan.baidu.com/s/1abcDEF?pwd=9z8y"],
    })
    without_code = routes._build_refill_source_urls({
        "urls": ["https://pan.baidu.com/s/1abcDEF"],
    })

    assert routes._refill_source_urls_contain_pass_code(with_code) is True
    assert routes._refill_source_urls_contain_pass_code(without_code) is False
    assert routes._refill_source_urls_contain_pass_code([]) is False


def test_baidu_host_match_rejects_lookalike_domains():
    """放宽只对真实百度域名生效，lookalike 不能被当成百度分享。"""
    positives = [
        "https://pan.baidu.com/s/1abcDEF",
        "https://yun.baidu.com/s/1abcDEF",
        "https://eyun.baidu.com/share/init?surl=AbC123",
        "https://pan.baidu.com/share/init?surl=AbC123",
    ]
    negatives = [
        "https://pan.baidu.com.evil.test/s/1abcDEF",
        "https://evilpan.baidu.com.attacker.test/s/1abcDEF",
        "https://notpan.baidu.com/s/1abcDEF",  # 不是 .baidu.com 的合法子域前缀
        "https://gofile.io/d/AbCd12",
        "not a url",
        "",
    ]

    for value in positives:
        assert routes._is_baidu_share_url(value) is True, value
    for value in negatives:
        assert routes._is_baidu_share_url(value) is False, value


# ---------------------------------------------------------------------------
# F4 回归：畸形 URL 不许把端点打成 500，也不许借"降级"放宽域名校验。
#
# 触发点有两个：
# 1) ``_strip_source_url_userinfo`` 里 ``parsed.port`` 在 try 之外——
#    ``https://user:pass@pan.baidu.com:99999/...`` / ``:bad`` 直接抛 ValueError；
# 2) ``_is_baidu_share_url`` 里 ``parsed.hostname`` 同类风险（畸形 IPv6 在
#    ``urlparse`` 阶段就抛，hostname 在部分版本也会抛）。
# 后果是 POST /api/download/tasks/{id}/refill-source-urls 返回 500——
# 而这个端点读取的正是用户自己粘贴进来的文本，畸形输入完全由用户可控。
# ---------------------------------------------------------------------------

# 覆盖三类：端口越界、端口非数字、畸形 IPv6；外加混合内嵌凭据的变体。
_MALFORMED_PORT_URLS = [
    "https://user:pass@pan.baidu.com:99999/s/1abcDEF?pwd=9z8y",
    "https://user:pass@pan.baidu.com:bad/s/1abcDEF?pwd=9z8y",
    "https://pan.baidu.com:99999/s/1abcDEF?pwd=9z8y",
    "https://pan.baidu.com:bad/share/init?surl=AbC123&pwd=9z8y",
    "https://user:pass@[::1]:99999/s/1abcDEF?pwd=9z8y",
    "https://user@:99999/s/1abcDEF?pwd=9z8y",
    "https://[bad/s/1abcDEF?pwd=9z8y",  # urlparse 直接 ValueError
    "https://user:pass@pan.baidu.com:/s/1abcDEF?pwd=9z8y",  # 空端口
]


def test_refill_source_urls_tolerate_malformed_ports_without_raising():
    """畸形端口 / 畸形 IPv6 不能让端点抛异常（= 500），且凭据仍必须被抹掉。"""
    for raw in _MALFORMED_PORT_URLS:
        # 不抛就是核心断言：旧实现在 :99999 / :bad 上直接 ValueError。
        refill = routes._build_refill_source_urls({"urls": [raw]})
        display = routes._build_source_urls({"urls": [raw]})

        assert isinstance(refill, list), raw
        assert isinstance(display, list), raw
        for item in [*refill, *display]:
            assert "pass" not in item or "***" in item, f"{raw} -> {item}"
            assert "secretpass" not in item, f"{raw} -> {item}"
            assert "user:" not in item, f"{raw} -> {item}"


def test_malformed_port_urls_do_not_leak_pass_code_to_display_path():
    """畸形端口只影响"能不能解析"，不能顺手把展示脱敏的契约放宽掉。"""
    for raw in _MALFORMED_PORT_URLS:
        display = routes._build_source_urls({"urls": [raw]})
        assert all("9z8y" not in item for item in display), f"{raw} -> {display}"


def test_malformed_port_keeps_baidu_pass_code_on_refill_when_recognizable():
    """真百度的畸形端口链接：仍是同一分享入口，回填应保住提取码（不因端口丢功能）。"""
    refill = routes._build_refill_source_urls({
        "urls": ["https://pan.baidu.com:99999/s/1abcDEF?pwd=9z8y"],
    })

    assert len(refill) == 1
    assert "9z8y" in refill[0]


def test_is_baidu_share_url_never_raises_on_hostile_input():
    """域名判定对任何输入都只回答 True/False，绝不抛异常。"""
    hostile = [
        *_MALFORMED_PORT_URLS,
        "https://[bad/x",
        "https://%zz/s/x",
        "https://例え.テスト/s/x",
        "https:///s/1abc",
        "https://",
        "http://",
        "//pan.baidu.com/s/1abc",
        "",
        "   ",
        "not a url",
        "javascript:alert(1)",
        "https://pan.baidu.com./s/1abcDEF",
    ]
    for raw in hostile:
        result = routes._is_baidu_share_url(raw)
        assert isinstance(result, bool), f"{raw} -> {result!r}"


def test_malformed_port_does_not_relax_lookalike_domain_check():
    """降级不等于放宽：带畸形端口的 lookalike 域名仍必须被拒绝。"""
    lookalikes = [
        "https://pan.baidu.com.evil.test:99999/s/1abcDEF?pwd=9z8y",
        "https://pan.baidu.com.evil.test:bad/s/1abcDEF?pwd=9z8y",
        "https://evilpan.baidu.com.attacker.test:99999/s/1abcDEF?pwd=9z8y",
        "https://notpan.baidu.com:99999/s/1abcDEF?pwd=9z8y",
        "https://user:pass@pan.baidu.com.evil.test:99999/s/1abcDEF?pwd=9z8y",
    ]
    for raw in lookalikes:
        assert routes._is_baidu_share_url(raw) is False, raw

        # 拒绝的后果是走完整剥离链：提取码绝不能被保留下来。
        refill = routes._build_refill_source_urls({"urls": [raw]})
        assert all("9z8y" not in item for item in refill), f"{raw} -> {refill}"


def test_malformed_url_in_batch_does_not_drop_healthy_urls():
    """一条坏数据只跳过自己，同批健康链接必须照常返回。"""
    refill = routes._build_refill_source_urls({
        "urls": [
            "[::1 畸形",
            "https://pan.baidu.com/s/1abcDEF?pwd=9z8y",
            "https://user:pass@pan.baidu.com:99999/s/1bad?pwd=1111",
            "https://pan.baidu.com/s/1second?pwd=abcd",
        ],
    })

    joined = "\n".join(refill)
    assert "https://pan.baidu.com/s/1abcDEF?pwd=9z8y" in refill
    assert "https://pan.baidu.com/s/1second?pwd=abcd" in refill
    # 坏数据那条仍按"剥凭据 + 保守不放宽"处理，但绝不带密码。
    assert "pass" not in joined.replace("***", "")


def test_collect_source_urls_survives_unhashable_and_weird_inputs():
    """metadata["urls"] 里混入非字符串项也不能打挂收集流程。"""
    refill = routes._build_refill_source_urls({
        "urls": [
            None,
            42,
            {"unexpected": "dict"},
            ["nested", "list"],
            b"https://pan.baidu.com/s/1abcDEF?pwd=9z8y",
            "https://pan.baidu.com/s/1second?pwd=abcd",
        ],
    })

    assert isinstance(refill, list)
    assert any("1second" in item for item in refill)


def test_refill_endpoint_returns_200_for_malformed_port_urls(monkeypatch):
    """端点层：畸形端口 URL 必须正常返回 payload，而不是抛 500。"""
    import asyncio

    task = Task(
        task_type=TaskType.BAIDU_NETDISK_DOWNLOAD,
        source_path="pan.baidu.com",
        metadata={
            "task_domain": "baidu_netdisk",
            "download_mode": "baidu_netdisk",
            "urls": list(_MALFORMED_PORT_URLS),
        },
    )
    _patch_task_engine(monkeypatch, task)

    payload = asyncio.run(routes.download_task_refill_source_urls(task.id))

    assert payload["success"] is True
    assert isinstance(payload["urls"], list)
    assert isinstance(payload["display_urls"], list)
    # 内嵌密码一条都不许进响应体。
    serialized = json.dumps(payload, ensure_ascii=False)
    assert "secretpass" not in serialized


# ---------------------------------------------------------------------------
# F8 回归：剥离首个参数时不能把 "?" 分隔符一起吃掉。
#
# 旧实现用 `(?:^|[?&#])(?:keys)=[^&#]*` 做 sub，正则把前面的分隔符也匹配进去，
# 于是 `?pwd=x&foo=bar` 剥完变成 `&foo=bar` —— "?" 丢了，链接畸形不可用；
# 更麻烦的是剩下的 `&foo=bar` 已经不在 query 位置上，
# 后续 mask_http_download_url 认不出它，残留参数可能整段逃过脱敏。
# ---------------------------------------------------------------------------

# 队长实测的四类输入 + 追加的多参数 / fragment 组合。
_DANGLING_SEPARATOR_CASES = [
    ("https://pan.baidu.com/s/1abc?pwd=9z8y&foo=bar", "https://pan.baidu.com/s/1abc?foo=bar"),
    ("https://pan.baidu.com/s/1abc?token=SECRET&keep=visible", "https://pan.baidu.com/s/1abc?keep=visible"),
    ("https://example.com/file?token=SECRET&keep=visible", "https://example.com/file?keep=visible"),
    ("https://pan.baidu.com/s/1abc?foo=bar&pwd=9z8y", "https://pan.baidu.com/s/1abc?foo=bar"),
]


def test_strip_secrets_keeps_query_separator_intact():
    """首个参数被剥离后必须补回 "?"，而不是留下以 & 开头的畸形链接。"""
    for raw, expected in _DANGLING_SEPARATOR_CASES:
        assert routes._strip_source_url_secrets(raw) == expected, raw
        assert "?&" not in routes._strip_source_url_secrets(raw), raw


def test_strip_secrets_never_emits_leading_ampersand():
    """任何输入都不许产出 `&` 开头的参数残段（= 丢失 "?" 的畸形形态）。"""
    inputs = [
        *(raw for raw, _ in _DANGLING_SEPARATOR_CASES),
        "https://x.test/a?token=S&b=1&pwd=2&c=3",
        "https://x.test/a?pwd=1&pwd=2&keep=3",
        "https://x.test/a?token=1",
        "https://x.test/a?token=1#frag",
        "https://x.test/a?token=1&sig=2#frag",
        "https://x.test/a#token=1",
        "https://x.test/a#token=1&keep=2",
        "https://x.test/a?",
        "https://x.test/a?&&",
        "https://x.test/a?token=1&",
        "https://x.test/a?&token=1",
        "https://pan.baidu.com/s/1abc?randsk=R&bdstoken=B&cookie=C&secret=S&keep=1",
    ]
    for raw in inputs:
        stripped = routes._strip_source_url_secrets(raw)
        # 去掉 scheme://host/path 后，参数部分不能以 "&" 开头。
        after_path = stripped.split("?", 1)
        if len(after_path) == 2:
            query = after_path[1].split("#", 1)[0]
            assert not query.startswith("&"), f"{raw} -> {stripped}"
            assert not query.endswith("&"), f"{raw} -> {stripped}"
        assert "?&" not in stripped, f"{raw} -> {stripped}"
        assert not re.search(r"&(&)+", stripped), f"{raw} -> {stripped}"


def test_strip_secrets_preserves_remaining_params_and_fragment():
    """剥离只去掉命中的键：其余参数、顺序与 fragment 都要逐字保留。"""
    assert routes._strip_source_url_secrets(
        "https://x.test/a?token=S&b=1&pwd=2&c=3",
    ) == "https://x.test/a?b=1&c=3"
    assert routes._strip_source_url_secrets(
        "https://x.test/a?pwd=1#anchor",
    ) == "https://x.test/a#anchor"
    assert routes._strip_source_url_secrets(
        "https://x.test/a?b=1#pwd=2",
    ) == "https://x.test/a?b=1"
    # 非提取码的 fragment 内容必须原样保留。
    assert routes._strip_source_url_secrets(
        "https://x.test/a#/route/1",
    ) == "https://x.test/a#/route/1"


def test_strip_secrets_still_removes_every_sensitive_key():
    """F8 改的是分隔符处理，不能顺手把敏感项剥离放宽掉。"""
    raw = (
        "https://pan.baidu.com/s/1abcDEF?pwd=9z8y&token=SECRETTOKEN"
        "&access_token=ACCESSTOKEN&refresh_token=REFRESHTOKEN&sign=SIGVALUE"
        "&signature=SIGNATUREVAL&expires=1234567890&auth=AUTHVAL&key=KEYVAL"
        "&secret=MYSECRET&session=SESSVAL&ticket=TICKETVAL&cookie=CKVAL"
        "&bdstoken=BDTOKEN&randsk=RANDSKVALUE&password=PWVALUE&passcode=PCVAL"
        "&pass_code=PCODEVAL&code=CODEVAL&keep=visible"
    )
    stripped = routes._strip_source_url_secrets(raw)

    assert stripped == "https://pan.baidu.com/s/1abcDEF?keep=visible"
    for leaked in (
        "9z8y", "SECRETTOKEN", "ACCESSTOKEN", "REFRESHTOKEN", "SIGVALUE",
        "SIGNATUREVAL", "1234567890", "AUTHVAL", "KEYVAL", "MYSECRET",
        "SESSVAL", "TICKETVAL", "CKVAL", "BDTOKEN", "RANDSKVALUE",
        "PWVALUE", "PCVAL", "PCODEVAL", "CODEVAL",
    ):
        assert leaked not in stripped, f"{leaked} 仍在 {stripped}"


def test_source_urls_display_path_keeps_query_separator():
    """展示路径同样受益：source_urls 里不能再出现 `&key=...` 这种畸形残段。

    pwd 仍必须被剥离（展示脱敏契约不变），只是剥离后链接要仍然合法。
    """
    urls = routes._build_source_urls({
        "urls": [
            "https://pan.baidu.com/s/1abc?pwd=9z8y&foo=bar",
            "https://pan.baidu.com/s/1abc?token=SECRET&keep=visible",
            "https://example.com/file?token=SECRET&keep=visible",
        ],
    })

    for item in urls:
        assert "9z8y" not in item
        assert "SECRET" not in item
        # 有形如 "&key=value" 却没 "?" 的残段，就说明 "?" 被吃掉了。
        head = item.split("#", 1)[0]
        assert "?" in head or "&" not in head, f"畸形残留: {item}"


def test_refill_path_keeps_query_separator_for_baidu_and_non_baidu():
    """回填路径：百度保留 pwd 时链接要合法；非百度仍走完整剥离且同样合法。"""
    refill = routes._build_refill_source_urls({
        "urls": [
            "https://pan.baidu.com/s/1abc?pwd=9z8y&foo=bar",
            "https://pan.baidu.com/s/1abc?token=SECRET&keep=visible",
            "https://example.com/file?token=SECRET&keep=visible",
            "https://gofile.io/d/AbCd12?token=SECRET&keep=visible",
        ],
    })

    # 百度分享：pwd 与 foo 都在，且仍在 query 位置。
    assert refill[0] == "https://pan.baidu.com/s/1abc?pwd=9z8y&foo=bar"
    # 百度分享剥掉 token 后，keep 仍在 query 位置。
    assert refill[1] == "https://pan.baidu.com/s/1abc?keep=visible"
    # 非百度：与展示路径一致，通篇不带 SECRET。
    assert all("SECRET" not in item for item in refill)
    for item in refill:
        head = item.split("#", 1)[0]
        assert "?" in head or "&" not in head, f"畸形残留: {item}"


def test_dangling_separator_fix_does_not_widen_display_contract():
    """F8 修完之后，展示路径的 pwd 剥离契约必须一字不动。"""
    display = routes._build_source_urls({
        "urls": [
            "https://pan.baidu.com/s/1abc?pwd=9z8y&foo=bar",
            "https://pan.baidu.com/s/1abc?foo=bar&pwd=9z8y",
            "https://pan.baidu.com/share/init?surl=AbC123&pwd=9z8y",
        ],
    })

    for item in display:
        assert "9z8y" not in item, item


# ---------------------------------------------------------------------------
# 端点层：回填走单独的 POST，状态响应里绝不出现提取码。
# ---------------------------------------------------------------------------

class _FakeTaskEngine:
    """只实现回填端点用到的最小接口，避免把任务引擎整条链路拖进单测。"""

    def __init__(self, task):
        self._task = task

    def get_task(self, task_id):
        return self._task if task_id == getattr(self._task, "id", None) else None


def _patch_task_engine(monkeypatch, task):
    """回填端点内部惰性导入 get_task_engine，必须打在源模块上才生效。"""
    from app.core import task_engine as task_engine_module

    monkeypatch.setattr(task_engine_module, "get_task_engine", lambda: _FakeTaskEngine(task))


def _baidu_task_with_pass_code():
    return Task(
        task_type=TaskType.BAIDU_NETDISK_DOWNLOAD,
        source_path="pan.baidu.com",
        metadata={
            "task_domain": "baidu_netdisk",
            "download_mode": "baidu_netdisk",
            "urls": [
                "https://pan.baidu.com/s/1abcDEF?pwd=9z8y",
                "https://pan.baidu.com/s/1second?pwd=abcd",
            ],
            "resolved_urls": [
                "https://cdn.baidu.example/download/SIGNED-TOKEN/file.zip?expires=1&sig=abc",
            ],
        },
    )


def test_refill_endpoint_returns_pass_codes_and_no_signed_links(monkeypatch):
    """端点返回的 urls 带提取码，但不含任何签名直链 / 服务端凭据。"""
    import asyncio

    task = _baidu_task_with_pass_code()
    _patch_task_engine(monkeypatch, task)

    payload = asyncio.run(routes.download_task_refill_source_urls(task.id))

    assert payload["success"] is True
    assert payload["has_pass_code"] is True
    assert payload["urls"] == [
        "https://pan.baidu.com/s/1abcDEF?pwd=9z8y",
        "https://pan.baidu.com/s/1second?pwd=abcd",
    ]
    assert payload["display_urls"] == [
        "https://pan.baidu.com/s/1abcDEF",
        "https://pan.baidu.com/s/1second",
    ]
    serialized = json.dumps(payload, ensure_ascii=False)
    assert "SIGNED-TOKEN" not in serialized
    assert "expires=1" not in serialized


def test_refill_endpoint_status_path_stays_masked(monkeypatch):
    """同一个任务的状态序列化里 source_urls 仍必须是无码版本。"""
    task = _baidu_task_with_pass_code()

    payload = routes._serialize_http_download_task(task)

    assert payload["source_urls"] == [
        "https://pan.baidu.com/s/1abcDEF",
        "https://pan.baidu.com/s/1second",
    ]
    assert "9z8y" not in json.dumps(payload["source_urls"], ensure_ascii=False)
    # task_metadata 白名单里也不能混进完整 urls。
    assert "9z8y" not in json.dumps(payload["task_metadata"], ensure_ascii=False)


def test_refill_endpoint_rejects_unsupported_task_channel(monkeypatch):
    """非下载通道直接 400，避免成为通用的任务 metadata 读取口子。"""
    import asyncio

    from fastapi import HTTPException

    task = Task(
        task_type=TaskType.EXTRACT,
        source_path="/tmp/a.zip",
        metadata={"urls": ["https://pan.baidu.com/s/1abcDEF?pwd=9z8y"]},
    )
    _patch_task_engine(monkeypatch, task)

    try:
        asyncio.run(routes.download_task_refill_source_urls(task.id))
    except HTTPException as exc:
        assert exc.status_code == 400
    else:  # pragma: no cover - 走到这里说明门禁失效
        raise AssertionError("非下载任务不应能取回填链接")


def test_refill_endpoint_404_for_unknown_task(monkeypatch):
    """未知任务 id 返回 404，不泄漏任何内容。"""
    import asyncio

    from fastapi import HTTPException

    task = _baidu_task_with_pass_code()
    _patch_task_engine(monkeypatch, task)

    try:
        asyncio.run(routes.download_task_refill_source_urls("no-such-task"))
    except HTTPException as exc:
        assert exc.status_code == 404
    else:  # pragma: no cover
        raise AssertionError("未知任务应返回 404")
