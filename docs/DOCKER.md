# Docker 部署指南

## 目录

- [快速部署](#快速部署)
- [Unraid 部署](#unraid-部署)
- [文件权限（PUID / PGID / UMASK）](#文件权限puid--pgid--umask)
- [目录映射说明](#目录映射说明)
- [常见问题](#常见问题)

---

## 快速部署

### Docker Compose（推荐）

```yaml
version: '3.8'

services:
  kikoerumanager:
    image: ghcr.io/giantwiki/kikoerumanager:latest
    container_name: kikoerumanager
    ports:
      - "8000:8000"
    environment:
      - PUID=1000
      - PGID=1000
      - TZ=Asia/Shanghai
    volumes:
      - ./config:/app/config
      - ./data:/app/data
      - /path/to/input:/input
      - /path/to/library:/library
      - /path/to/temp:/temp
    restart: unless-stopped
```

启动：
```bash
docker-compose up -d
```

### Docker CLI

```bash
docker run -d \
  --name kikoerumanager \
  -p 8000:8000 \
  -v ./config:/app/config \
  -v ./data:/app/data \
  -v /path/to/input:/input \
  -v /path/to/library:/library \
  -v /path/to/temp:/temp \
  -e TZ=Asia/Shanghai \
  ghcr.io/giantwiki/kikoerumanager:latest
```

---

## Unraid 部署

### 方法 1：Community Applications

1. 打开 Unraid Web 界面，进入 **Apps** 标签
2. 搜索 "KikoeruManager"
3. 点击安装，配置映射路径

### 方法 2：手动模板

1. 在 Unraid 中进入 **Docker** → **Add Container**
2. 配置以下映射：

| 容器路径 | 说明 | 建议映射 |
|---------|------|---------|
| `/app/config` | 配置文件 | `appdata/kikoerumanager/config` |
| `/app/data` | 数据库和日志 | `appdata/kikoerumanager/data` |
| `/input` | 待处理压缩包 | 下载目录 |
| `/temp` | 解压临时文件 | SSD 缓存目录 |
| `/library` | 整理好的作品库 | 媒体库目录 |
| `/existing` | 已有作品（可选） | 已有作品目录 |
| `/processed` | 已处理压缩包（可选） | 备份目录 |

在 Unraid 上务必同时设置 **`PUID=99`** 和 **`PGID=100`**（对应 `nobody` / `users`），
否则下载与解压产出的文件属主是容器内的 root，宿主的 SMB 共享用户只能读、无法改名或删除。
详见下方「文件权限问题」。

---

## 文件权限（PUID / PGID / UMASK）

容器默认以 root 运行。root 生成的文件属主是 `root:root`，在 Unraid / 群晖这类
「Docker 跑 root、SMB 共享用普通用户」的部署里，宿主机用户只能读、不能写。
表现为：网盘下载、解压、重命名落地之后的文件，在文件管理器里改不动、删不掉。

设置以下环境变量即可让应用以宿主用户身份运行：

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `PUID` | `0` | 应用进程的 UID。Unraid 用 `99`，群晖常见 `1000`，用 `id <你的SMB用户>` 查 |
| `PGID` | `0` | 应用进程的 GID。Unraid 用 `100`（`users`），群晖常见 `1000` |
| `UMASK` | `0002` | 新建文件 / 目录的权限掩码。`0002` 表示组成员可写 |

三者都保持默认时行为与旧版本完全一致（root 运行），不会影响既有部署。

### 关于 UMASK 的一个明确限制

`umask` **只能去掉权限位，不能增加权限位**。压缩包内部记录的权限是 `644` / `755` 时，
解压出来的文件仍然是 `644` / `755`，`UMASK=0002` 无法把它变成 `664` / `775`。

因此解决共享库写权限的正确做法是设置 `PUID` / `PGID`：让产出文件的属主就是你的 SMB 用户，
属主位本身已带 `rw`，不依赖组权限。`UMASK` 只负责保证同组的其他用户也能写。

### 生效前的一次性处理

`PUID` / `PGID` 只对**之后新生成**的文件生效。已经在 `root` 名下的历史文件需要手动转换一次：

```bash
# Unraid 上在宿主机执行（把路径换成你的实际共享目录）
chown -R 99:100 /mnt/user/SoundWork/库存
```

### Q: 升级后 PikPak / 百度网盘下载报 `[Errno 13] Permission denied: '/input/.aria2-rpc/session.txt'`

这是从「以 root 运行」切到 `PUID` / `PGID` 的**一次性遗留问题**，不是下载器坏了：

- 旧版本以 root 运行时，aria2 把会话文件写在 `/input/.aria2-rpc/session.txt`，
  百度网盘把暂存目录建在 `/input/.baidu-netdisk-staging`。
- 降权后进程身份变了，这些目录仍是 `root` 属主：能进去（`755` 给了 `x`），但写不了。
- 新版本已经处理：aria2 会话文件改到 `DATA_PATH`（`/app/data`）下，
  容器启动时也会对上面两个目录补一次属主。

如果仍报错（例如下载根不在默认位置、或容器启动时目录还不存在），在宿主机补一次属主即可：

```bash
# 把 /mnt/user/下载目录 换成你的下载根；只改这两个目录，不要递归整卷
chown -R 99:100 /mnt/user/下载目录/.aria2-rpc
chown -R 99:100 /mnt/user/下载目录/.baidu-netdisk-staging
```

> 注意：`/input` 通常是宿主机挂载的业务卷，容器**不会**对它做递归 `chown`
> （几十万条目会让启动长时间卡在改属主上）。只有上面这两个控制目录会被自动修正。

### Q: 文件权限问题

先确认容器内进程身份：

```bash
docker exec kikoerumanager id
# uid=0(root) → 还在 root 运行，设置 PUID/PGID
# uid=99(nobody) gid=100(users) → 已生效
```

如果已经是普通用户仍然写不了，再检查目录本身的属主：

```bash
ls -ld /mnt/user/你的共享目录
```

确实需要时再放宽权限（这是兜底手段，优先用 PUID/PGID 而不是 777）：

```bash
chmod -R 777 /path/to/library
chmod -R 777 /path/to/temp
```


## 目录映射说明

### 必须映射

| 路径 | 说明 |
|------|------|
| `/app/config` | 配置文件目录 |
| `/app/data` | 数据库、日志 |
| `/input` | 待处理压缩包 |
| `/library` | 整理后的作品库 |
| `/temp` | 解压临时目录（建议 SSD） |

### 可选映射

| 路径 | 说明 |
|------|------|
| `/existing` | 已有作品文件夹 |
| `/processed` | 已处理压缩包备份 |
| `/Subtitles` | ASMR 同步字幕目录 |

### 数据流

```
/input（下载目录）
    ↓ 监视器检测
/temp（解压）
    ↓ 获取元数据、重命名、分类
/library（作品库）
    ↓
/processed（可选备份）
```

---

## 常见问题

### Q: 无法访问 Web 界面

1. 检查容器状态：`docker ps | grep kikoerumanager`
2. 查看日志：`docker logs kikoerumanager`
3. 确认端口未被占用

### Q: 文件权限问题

见上文「[文件权限（PUID / PGID / UMASK）](#文件权限puid--pgid--umask)」。
简单说：设置 `PUID` / `PGID` 让容器以你的 SMB 用户身份运行，历史遗留的 root 文件用
`chown -R 99:100 <目录>` 转换一次。`chmod -R 777` 只是兜底，不要当首选。

### Q: 如何更新

```bash
docker-compose pull
docker-compose up -d
```

### Q: 备份建议

**必须备份**：
- `/app/data/app.db` - 数据库
- `/app/config/config.yaml` - 配置文件

---

## 性能优化

1. **临时目录使用 SSD**：解压大文件时显著提升速度
2. **调整文件描述符**：
   ```yaml
   ulimits:
     nofile:
       soft: 65536
       hard: 65536
   ```

## 技术支持

- **GitHub Issues**: https://github.com/GiantWiki/KikoeruManager/issues
- **API 文档**: http://localhost:8000/docs
