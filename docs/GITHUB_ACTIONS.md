# GitHub Actions 镜像构建

推送到 GitHub 的任意分支会在内网自托管 Runner 上执行测试、构建镜像，并推送到：

- `aisfh5.com:9091/nexusai/nexusai-dispatcher:vYYYYMMDDHHMMSS`

在 GitHub 仓库的 `Settings → Secrets and variables → Actions` 添加以下 Repository Secrets：

- `REGISTRY_USERNAME`
- `REGISTRY_PASSWORD`

Runner 必须运行在可访问 `aisfh5.com:9091` 的 Linux 构建机上，安装 Docker，并带有 `self-hosted`、`linux`、`docker` 标签。不要在 GPU Worker 或生产 Dispatcher 上运行 Runner。
