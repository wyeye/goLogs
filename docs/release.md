# 公网发布手册（Release Guide）

本文档说明如何将 goLogs 的服务端二进制、Docker 镜像以及 Go / Java / Python / Node.js 四语言 SDK 发布到公网仓库。所有发布流程均已配置为 GitHub Actions 标签触发（见 `.github/workflows/release-*.yml`）。

## 1. 仓库与制品总览

| 组件 | 公网渠道 | 包名 / 坐标 | 触发 Tag 规范 | 工作流 |
|---|---|---|---|---|
| 服务端二进制 & 镜像 | GitHub Releases + GHCR | `ghcr.io/wyeye/gologs` | `v0.1.0` | [release-server.yml](../.github/workflows/release-server.yml) |
| Go SDK（核心） | `proxy.golang.org` + GitHub Releases | `github.com/wyeye/goLogs/sdk/go` | `sdk/go/v0.1.0` | [release-go.yml](../.github/workflows/release-go.yml) |
| Go SDK（Gin 中间件） | `proxy.golang.org` + GitHub Releases | `github.com/wyeye/goLogs/sdk/go/middleware/gin` | `sdk/go/middleware/gin/v0.1.0` | [release-go.yml](../.github/workflows/release-go.yml) |
| Java SDK（9 个模块，含 `golog-all`） | Maven Central（Sonatype Central Portal） | `io.github.wyeye:*` | `sdk/java/v0.1.0` | [release-java.yml](../.github/workflows/release-java.yml) |
| Python SDK | PyPI | `golog-sdk` | `sdk/python/v0.1.0` | [release-python.yml](../.github/workflows/release-python.yml) |
| Node.js SDK | GitHub Packages（`@wyeye/golog-sdk`；公网 npmjs 待发） | `@wyeye/golog-sdk` | `sdk/node/v0.1.0` | [release-node.yml](../.github/workflows/release-node.yml) |

> **推荐首次发布顺序**：先推送代码到 GitHub 默认分支（`main`）并确认 CI 全绿，然后依次发布：
> 1. Go 核心 SDK（`sdk/go/v0.1.0`）→ 2. Go Gin 中间件（先固定依赖版本再打 `sdk/go/middleware/gin/v0.1.0`）→ 3. Python SDK（`sdk/python/v0.1.0`）→ 4. Java SDK（`sdk/java/v0.1.0`）→ 5. Node.js SDK（`sdk/node/v0.1.0`）→ 6. 服务端（`v0.1.0`）。

---

## 2. 一次性平台前置配置（首次发布前）

### 2.1 Go Modules（无需额外账号）

仓库公开后，只要推送符合子模块路径规范的 Git Tag，Go 官方代理 `proxy.golang.org` 会自动抓取并索引。

### 2.2 Python PyPI（Trusted Publishing / OIDC，零长期密钥）

1. 登录 [PyPI](https://pypi.org/)，进入 **Your account → Publishing → Add a new pending publisher**（首次发布前用 pending publisher）：
   - **PyPI Project Name**: `golog-sdk`
   - **Owner**: `wyeye`
   - **Repository name**: `goLogs`
   - **Workflow name**: `release-python.yml`
   - **Environment name**: `pypi`
2. 在 GitHub 仓库 **Settings → Environments** 新建名为 `pypi` 的 Environment（可按需设置保护规则，如要求审核）。

### 2.2b Node.js npm（GitHub Packages 主渠道 + 可选 npmjs）

> 现状：`sdk/node/package.json` 的包名是 **`@wyeye/golog-sdk`**，`@wyeye/golog-sdk@0.1.0` 已发布到 **GitHub Packages**（主渠道，使用仓库内置 `GITHUB_TOKEN` 的 `packages: write` 权限发布，无需额外 Secret；消费端读取公开包仍需带 `read:packages` 权限的 Token）。版本文件、Release 上的 tarball 与消费端导入路径都统一为 `@wyeye/golog-sdk`（tarball 文件名是 npm 去掉 scope 后的 `wyeye-golog-sdk-0.1.0.tgz`）。下面步骤只用于可选的公网 npmjs 首发（同样发布当前 tarball / 包名 `@wyeye/golog-sdk`）。

1. 在 [npmjs.com](https://www.npmjs.com/) 登录发布账号，确认拥有 `@wyeye` scope（或有权发布 `@wyeye/golog-sdk`）。若将来要改为无 scope 的 `golog-sdk`，必须同时修改 `sdk/node/package.json` 的 `name`、全部示例/文档导入路径与工作流的 tarball 匹配模式；当前工作流不会自动改名。
2. 生成 **Automation** 类型的 Access Token，加入 GitHub 仓库 **Settings → Secrets → Actions**，名为 `NPM_TOKEN`；未配置时 `publish-npmjs` Job 会跳过，不影响 GitHub Packages 发布。
3. 在 **Settings → Environments** 新建名为 `npm` 的 Environment（可按需要求审核）。
4. 工作流以 `--provenance` 发布，需要 `id-token: write`（已配置）。

> 该工作流尚未在真实 npm 上跑通过；首次打 tag 前请在本地验证 `cd sdk/node && npm ci && npm run typecheck && npm test && npm run build && npm pack`，必要时对生成的 `wyeye-golog-sdk-0.1.0.tgz` 执行 `npm publish --dry-run`。`workflow_dispatch` 会走与 tag 相同的构建/发布 Job（并非 dry-run），不要用它做只读演练。

### 2.3 Java Maven Central（Sonatype Central Portal）

1. 使用 GitHub 账号（`wyeye`）直接登录 [Sonatype Central Portal](https://central.sonatype.com/)，系统会自动验证并授予命名空间 **`io.github.wyeye`**，**无需自有域名或 DNS TXT 验证**。
2. 在 Central Portal **Account → Generate User Token** 生成发布令牌（获得 `username` 与 `password`）。
3. 生成并发布 GPG 签名公钥（Maven Central 强制要求 `.asc` 签名）：
   ```bash
   gpg --full-generate-key   # 选择 RSA 4096 或 Ed25519
   KEY_ID=$(gpg --list-secret-keys --keyid-format LONG | awk '/sec/{print $2}' | cut -d/ -f2 | head -n1)
   # 上传公钥到公钥服务器（至少推两个，等待几分钟同步）
   gpg --keyserver keyserver.ubuntu.com --send-keys "$KEY_ID"
   gpg --keyserver keys.openpgp.org --send-keys "$KEY_ID"
   # 导出 ASCII 私钥用于 GitHub Secrets
   gpg --armor --export-secret-keys "$KEY_ID"
   ```
4. 在 GitHub 仓库 **Settings → Environments** 新建名为 `maven-central` 的 Environment，并在其中配置 4 个 Secrets：
   - `CENTRAL_USERNAME`：Central Portal User Token 用户名
   - `CENTRAL_PASSWORD`：Central Portal User Token 密码
   - `MAVEN_GPG_PRIVATE_KEY`：上一步导出的完整 ASCII 私钥文本
   - `MAVEN_GPG_PASSPHRASE`：GPG 私钥口令

### 2.4 GHCR 容器镜像（GitHub Packages）

- `release-server.yml` 使用仓库内置的 `GITHUB_TOKEN`（`packages: write`）直接推送到 `ghcr.io/wyeye/gologs`，无需额外配置 Secret。
- 首次推送完成后，在 GitHub 个人/仓库的 **Packages → gologs → Package settings** 将可见性设为 **Public**，公网用户即可直接 `docker pull ghcr.io/wyeye/gologs:v0.1.0`。

---

## 3. 各组件发布步骤

### 3.1 Go SDK

1. 发布核心模块 `sdk/go`：
   ```bash
   git tag -a sdk/go/v0.1.0 -m "Go SDK v0.1.0"
   git push github sdk/go/v0.1.0
   ```
2. 待 `proxy.golang.org` 索引到 `sdk/go/v0.1.0` 后，确认 `sdk/go/middleware/gin/go.mod` 的 `require github.com/wyeye/goLogs/sdk/go` 与本次发布的 `sdk/go` 版本一致（当前仓库已固定为 `v0.1.0`；发布新版本时改成对应的 `vX.Y.Z`）。文件底部的 `replace github.com/wyeye/goLogs/sdk/go => ../..` 仅供仓库内本地开发/测试使用，外部消费者拉取依赖时 Go 会自动忽略依赖模块中的 `replace`，但 `require` 必须是真实已发布版本号。`release-go.yml` 会校验 tag 与 `sdk/go/version.go` 及 `middleware/gin/go.mod` 的 require 版本一致，不一致会直接失败：
   ```bash
   cd sdk/go/middleware/gin
   go mod edit -require=github.com/wyeye/goLogs/sdk/go@v0.1.0
   go test -race ./...
   git add go.mod go.sum
   git commit -m "chore(sdk-go): pin middleware/gin to sdk/go v0.1.0"
   git push github main

   git tag -a sdk/go/middleware/gin/v0.1.0 -m "Go SDK Gin Middleware v0.1.0"
   git push github sdk/go/middleware/gin/v0.1.0
   ```
3. 消费端验证：
   ```bash
   go get github.com/wyeye/goLogs/sdk/go@v0.1.0
   go get github.com/wyeye/goLogs/sdk/go/middleware/gin@v0.1.0
   ```

### 3.2 Python SDK

1. 确认 [sdk/python/src/golog/_version.py](../sdk/python/src/golog/_version.py) 中的 `__version__` 与目标版本一致（如 `"0.1.0"`），提交并推送。
2. 打标签触发自动发布：
   ```bash
   git tag -a sdk/python/v0.1.0 -m "Python SDK v0.1.0"
   git push github sdk/python/v0.1.0
   ```
3. 消费端验证：
   ```bash
   pip install golog-sdk==0.1.0
   pip install 'golog-sdk[fastapi,httpx]==0.1.0'
   ```

### 3.2b Node.js SDK

1. 确认 [sdk/node/package.json](../sdk/node/package.json) 的 `version` 与 [sdk/node/src/version.ts](../sdk/node/src/version.ts) 的 `VERSION` 都等于目标版本（工作流会校验它们与 tag 一致），提交并推送。
2. 打标签触发自动发布：
   ```bash
   git tag -a sdk/node/v0.1.0 -m "Node SDK v0.1.0"
   git push github sdk/node/v0.1.0
   ```
3. 消费端验证（GitHub Packages，需带 `read:packages` 权限的 Token）：
   ```bash
   cat >> .npmrc <<'EOF'
@wyeye:registry=https://npm.pkg.github.com
//npm.pkg.github.com/:_authToken=${GITHUB_TOKEN}
EOF
   npm i @wyeye/golog-sdk@0.1.0
   ```
   免登录时可改用 Release 上的 tarball：`npm i https://github.com/wyeye/goLogs/releases/download/sdk/node/v0.1.0/wyeye-golog-sdk-0.1.0.tgz`（包名与导入路径仍为 `@wyeye/golog-sdk`）。

### 3.3 Java SDK

1. 本地预检（无需 GPG 密钥，验证全部 9 个模块——含 `golog-all`——均产出 JAR / `-sources.jar` / `-javadoc.jar` 且测试全过）：
   ```bash
   cd sdk/java
   JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 mvn -B -Prelease -Dgpg.skip=true verify
   ```
2. 打标签触发自动发布（工作流会自动执行 `mvn versions:set` 去掉 `-SNAPSHOT`，签名并推送至 Central Portal，同时把 `golog-all-<version>.jar` 附到 GitHub Release）：
   ```bash
   git tag -a sdk/java/v0.1.0 -m "Java SDK v0.1.0"
   git push github sdk/java/v0.1.0
   ```
3. 也可在 GitHub Actions 中手动触发 `Release Java SDK (Maven Central)`，将 `auto_publish` 设为 `false` 以在 Central Portal 后台人工复核后再点 Publish。
4. 消费端验证（发布后约 10–30 分钟同步至 Maven Central）：
   ```xml
   <dependency>
     <groupId>io.github.wyeye</groupId>
     <artifactId>golog-spring-boot3-starter</artifactId>
     <version>0.1.0</version>
   </dependency>
   ```

### 3.4 服务端二进制与 Docker 镜像

1. 确认 `make ci`、`make web` 与 `make e2e` 通过。
2. 打服务端标签：
   ```bash
   git tag -a v0.1.0 -m "goLogs v0.1.0"
   git push github v0.1.0
   ```
3. 工作流完成后：
   - GitHub Releases 会自动附上 `golog-v0.1.0-linux-amd64.tar.gz`、`golog-v0.1.0-linux-arm64.tar.gz` 与 `SHA256SUMS.txt`；
   - 容器镜像 `ghcr.io/wyeye/gologs:0.1.0`（支持 `linux/amd64` 与 `linux/arm64`）可直接拉取。

---

## 4. 发布前检查清单

- [ ] CI 工作流（`.github/workflows/ci.yml`）全部 Job 通过（Go 单元/集成、Web UI、Java JDK 17/8、Python 3.10/3.12/3.13、Node 20/22/24）
- [ ] `make depcheck` 通过（DDD 依赖方向无违规）
- [ ] 四语言 SDK（Go / Java / Python / Node.js）一致性测试向量（`sdk/testdata/protocol/serialization.json`）均通过
- [ ] `golog-server config-check --config deploy/golog.example.yaml` 正常
- [ ] 对应文档（`README.md`、`README.zh-CN.md`、`docs/sdk-quickstart.md`、各 SDK README）版本号与示例已同步
