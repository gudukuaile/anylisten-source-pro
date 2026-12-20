# AnyListen Source Pro (`anylisten-source-pro`)

面向 [AnyListen](https://github.com/any-listen/any-listen) 的自用增强版 LX Music 音源脚本加载器插件。

## 上游致谢与协议说明

本项目基于以下开源项目二次修改而来，遵循 **Apache-2.0** 开源协议：

- 上游项目：[any-listen/any-listen-extension-lx-api-source-loader](https://github.com/any-listen/any-listen-extension-lx-api-source-loader)
- 开源协议：`Apache-2.0`

## 主要特性

- 兼容 LX Music 风格音源脚本（本地导入 / 远程订阅 / 导出）
- 支持 GitHub 原链与镜像加速链路自动去重与回退策略
- 支持音源健康检查（快检 / 全检 / 仅初始化）与自动启用有效音源
- 支持音源轮换与缓存开关

## 免责声明

- 本仓库**仅包含插件加载器本身**，不包含任何受版权保护的音频文件、私人订阅链接或第三方音源脚本。
- 请遵守相关法律法规及上游项目的开源协议。
- 关于 AnyListen 客户端是否支持下载：当前插件仅提供 `musicUrl` 接口向主程序返回播放直链，不含禁止下载限制；下载能力取决于 AnyListen 主程序实现。
