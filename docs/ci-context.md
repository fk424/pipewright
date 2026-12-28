# 流水线运行与 Git 上下文

执行图符合下述自动 Git 上下文条件时，源码阶段的 `git_source` 确认实际检出的提交，并将运行信息和 Git 元数据提供给依赖该阶段的脚本节点。
在脚本的 `commands` 中使用 Shell 环境变量即可读取，无需在流水线变量中手动配置。

## 可用变量

| 变量 | 含义 |
| --- | --- |
| `PIPELINE_ID` | 当前流水线运行 ID。节点重试创建新运行时使用新 ID。 |
| `DATETIME` | 当前运行的创建时间，使用 UTC，格式为 `yyyy-MM-dd HH:mm:ss`。 |
| `TIMESTAMP` | 与 `DATETIME` 对应的 Unix 秒级时间戳。 |
| `CI_COMMIT_TITLE` | 实际检出提交的提交信息首行。 |
| `CI_COMMIT_ID` | 实际提交的完整 SHA 前 7 位。 |
| `CI_COMMIT_SOURCE` | 项目源码地址，移除用户信息、查询参数和片段。 |
| `CI_COMMIT_REF_NAME` | 本次运行选择的分支或引用；未指定时使用项目默认分支，两者均为空时该值为空。 |
| `CI_COMMIT_AUTHOR` | 实际检出提交的作者名称，不包含邮箱。 |
| `CI_COMMIT_SHA` | 实际检出提交的完整 SHA。 |
| `PIPEWRIGHT_COMMIT_SHORT` | 实际提交的完整 SHA 前 7 位，与 `CI_COMMIT_ID` 相同；主要用于 `write_file` 内容或部署文件中的 `${PIPEWRIGHT_COMMIT_SHORT}` 占位替换。 |

`CI_COMMIT_ID` 与 `PIPEWRIGHT_COMMIT_SHORT` 是便于展示的短标识，不保证全局唯一。需要精确识别提交时使用 `CI_COMMIT_SHA`。
`CI_COMMIT_SHORT_SHA` 不作为系统变量自动注入，短 SHA 请使用 `CI_COMMIT_ID` 或 `PIPEWRIGHT_COMMIT_SHORT`。

## 运行环境

脚本容器（包括 `cns` 脚本节点）还会收到以下运行上下文变量，与是否存在源码阶段无关：

| 变量 | 含义 |
| --- | --- |
| `PIPEWRIGHT_SELECTED_ENVIRONMENT` | 手动触发页面明确选择的环境名；留空表示没有手动选择。自动触发时始终为空。 |
| `PIPEWRIGHT_RESOLVED_ENVIRONMENT` | 本次 Run 最终确定的环境名（手动选择或分支映射的结果）；未解析到环境时为空。 |

例如手动选择 `prod`、分支映射到 `test` 时，两个值都是 `prod`；不手动选择时前者为空、后者为 `test`。这些变量是平台注入的上下文，运行参数或节点变量中的同名键不能覆盖它们。旧的 `TARGET_ENV` 运行参数不等同于手动选择来源；如果运行参数显式提供了 `TARGET_ENV`，它会覆盖其他用户来源中的同名变量，但仍不能覆盖平台系统元数据。

```sh
printf 'selected=%s resolved=%s\n' "$PIPEWRIGHT_SELECTED_ENVIRONMENT" "$PIPEWRIGHT_RESOLVED_ENVIRONMENT"
```

## 在流水线中使用

在真实 DAG 流水线中设置一个源码阶段，并让使用变量的阶段直接或间接依赖它：

```yaml
version: 1
stages:
  - id: stg_src
    name: 流水线源
    kind: source
    jobs:
      - id: job_src
        name: 代码源
        type: git_source

  - id: stg_build
    name: 构建
    kind: build
    needs: [stg_src]
    jobs:
      - id: job_build
        name: 输出运行上下文
        type: script
        script:
          image: alpine:3
          commands:
            - |
              printf 'run=%s time=%s timestamp=%s\n' "$PIPELINE_ID" "$DATETIME" "$TIMESTAMP"
              printf 'source=%s ref=%s sha=%s id=%s\n' "$CI_COMMIT_SOURCE" "$CI_COMMIT_REF_NAME" "$CI_COMMIT_SHA" "$CI_COMMIT_ID"
              printf 'title=%s author=%s\n' "$CI_COMMIT_TITLE" "$CI_COMMIT_AUTHOR"
```

变量由脚本容器中的 Shell 展开；提交标题、作者和地址可能包含空格或特殊字符，引用时应加双引号。
示例会将这些值写入运行日志，使用前请确认仓库地址和提交信息适合公开给日志查看者。

系统变量由平台注入，运行参数、流水线变量、环境变量或上游输出中的同名值不能覆盖它们。

## 环境变量合并与优先级

脚本节点、远程脚本节点、写入文件节点和阶段后置步骤共存两套变量：无前缀的普通环境变量（如 `MYSQL_PASSWORD`）和原有带来源前缀的兼容别名（`PW_PROJ_VAR_*`、`PW_ENV_VAR_*`、`PW_PARAM_*` 及 `*_SECRET_*` 标记）。注入脚本的是进程环境变量（`KEY=VALUE`），不是 Shell 变量。普通变量按以下顺序合并，后者覆盖前者：

1. 运行参数
2. 上游 job 输出变量
3. 项目变量（「变量与缓存」）
4. 所选环境/凭据变量（「环境与凭据」）
5. 节点级 env（矩阵变量与 `script.env`，`script.env` 优先）
6. 运行参数中显式的 `TARGET_ENV`（覆盖上述所有用户来源）
7. 平台系统变量与项目/运行元数据
8. `PIPEWRIGHT_ENV`（内部步骤输出文件路径，最后注入）

上述来源同时保留带前缀别名：项目变量生成 `PW_PROJ_VAR_<KEY>`，环境/凭据变量生成 `PW_ENV_VAR_<KEY>`，运行参数生成 `PW_PARAM_<KEY>`。凭据的前缀别名值仍为 `[REDACTED]`，并附带 `PW_PROJ_VAR_SECRET_<KEY>=true` 或 `PW_ENV_VAR_SECRET_<KEY>=true`；真实值只通过无前缀普通变量在执行时解析。

`PIPEWRIGHT_*`、`CI_*`、`PIPELINE_ID`、`DATETIME`、`TIMESTAMP` 是系统保留名称：项目变量、环境变量、运行参数、上游输出和节点 env 中的同名键会被忽略，不能覆盖平台注入的值。`PW_PROJ_VAR_*`、`PW_ENV_VAR_*`、`PW_PARAM_*` 是生成别名的保留命名空间，用户来源中的同名原始键不会直接注入，仍可通过对应来源的兼容别名使用。`PIPEWRIGHT_ENV` 仅供步骤间输出回采使用。

凭据变量以凭据库引用保存，不在流水线配置中保留明文；执行脚本时才解析真实值，并注册日志脱敏。选中的凭据缺失或解析失败时不会回退到低优先级的同名值。节点级 `script.env` 已参与上述合并，可直接用于脚本节点。

## 部署文件与环境变量

`deploy_ssh` 只负责上传并发布 `dist`/`jar`/`archive` 等产物以及执行部署命令，不会自动生成或覆盖 `.env.runtime`，也不识别 `runtimeEnvFile` 配置。需要随发布目录提供的环境文件应由前置 `write_file` 或脚本节点生成，并通过 `dist`/部署文件声明打包上传。

`write_file` 节点在远程 Runner 主机工作区执行，每个节点只写一个文件：`filePath` 是相对工作区根目录的安全路径（支持 `.env` 等点文件，拒绝绝对路径、`..`、`.git` 和以 `-` 开头的路径）。节点有三种写入方式（按优先级从高到低）：

- `contentFile`：从工作区读取一个源文件（路径相对工作区根目录，例如 `templates/env.template`），把其文本写入 `filePath`。源文件可以是仓库内已提交的文件，也可以是本次运行中前面节点生成的文件。
- `content`：直接写文件文本，无需 `echo`/`print`。多行文本以字符串形式提供。
- `commands`（兼容别名 `lines`）：每行只写输出命令（如 `echo` / `print`），不要写 `> file` 重定向；命令在执行前逐条以字面形式记录到日志，随后输出对应结果。

`contentFile` 与 `content` 的文本都经 POSIX shell 的 heredoc 写入：默认（`expandVariables` 缺省或为真）`${VAR}` 与 `$VAR` 会按注入的环境变量展开（例如 `IMAGE_TAG=${PIPEWRIGHT_COMMIT_SHORT}` 会替换为短 SHA）；需要字面 `$` 时用 `\$` 转义（`\$VAR` / `\${VAR}` → 字面 `$VAR` / `${VAR}`，`\$\$` → 字面 `$$`）。设置 `expandVariables=false` 时改用带引号的 heredoc，整段原样写入、不做任何展开。

无论哪种方式，节点都负责截断、创建父目录，并先写同目录临时文件再原子 `mv` 替换目标文件。节点会获得与脚本节点相同的无前缀环境变量和 `PW_PROJ_VAR_*` / `PW_ENV_VAR_*` / `PW_PARAM_*` 兼容别名，凭据只在执行时解析。`write_file` 不支持本地或未绑定 Runner 的执行，也不会在恢复重建路径中静默降级；其 `filePath` 自动视为生成文件，列入 `deploymentFiles` 时从 Runner 工作区读取并随部署文件包上传。固定模板的 `.env` 应由流水线中的 `write_file` 节点生成，而不是从仓库复制。

## 源码阶段与重试

- 自动 Git 上下文的资格在执行前按展开后的实际图判断，节点重试使用冻结阶段和冻结依赖：有且仅有一个 `source` 阶段，且该阶段只包含一个 `git_source`；源码阶段无依赖、审批门、允许失败、旁挂服务或后置步骤。
- 自动 Git 上下文还要求其他阶段均直接或间接依赖源码阶段。所有阶段都未配置 `needs` 时，沿用阶段声明顺序的依赖；已有显式或冻结依赖保持原样。
- 源码阶段确认并绑定实际提交后，下游工作区按同一个 SHA 检出并校验。解析、持久化、元数据、检出或校验失败时阻止后继执行，不在运行中转入兼容模式。
- 同一次运行中，运行 ID、创建时间和 Git 上下文保持一致。节点重试继承原运行绑定的 SHA，按该 SHA 读取提交元数据，而不改用分支最新提交；新运行的 ID 和创建时间会变化。若原提交无法读取，重试会失败。

## Git 上下文兼容模式

不符合上述资格的图继续使用原 DAG 执行语义，包括源码阶段审批、post、旁挂服务、允许失败、多个 job、源码矩阵、前置依赖和独立分支。平台不改写阶段或依赖，也不切换到 legacy 固定流程。在执行计划记录成功后，仅写入一次兼容提示。

兼容模式不安装自动 Git 上下文，因此不保证本文九个新增系统变量或统一源码绑定；已有变量、检出、重试、审批和失败传播规则仍按原行为执行。是否采用兼容模式只由执行前的图资格决定。Kubernetes 准备、强制审批及冻结授权快照在两种模式下均保留。

## 适用范围与限制

- 这些变量适用于真实 DAG 执行器中已支持的下游脚本节点及脚本后置步骤；远程 runner 的后置步骤和输出变量回采仍受现有能力限制。旧版 legacy 固定流程不提供此变量契约。
- 变量不是任意 YAML 字段的模板替换，不会自动传入 Dockerfile 构建参数。SSH 部署目标机不会自动收到合并后的环境变量文件；需要时由 `write_file` 或脚本节点生成并通过 `deploymentFiles` 打包，且不会把变量自动展开进 `restartCommand` 等命令文本，需要在部署命令中引用该文件或显式读取。
- `push_image` 的 `${COMMIT_SHA}` 是现有镜像 tag 字段专用模板，不等同于通用 YAML 中的 `${CI_COMMIT_SHA}` 替换。
- 流水线即代码（PAC）当前先按分支读取 `.pipewright.yml`，再由源码节点确认提交。若两次读取之间分支发生变化，不能保证 YAML 与后续检出源码来自同一个提交。
- `CI_COMMIT_SOURCE` 不携带 URL 用户信息、查询参数或片段，但提交标题、作者及仓库路径仍可能包含敏感内容；凭据应通过平台凭据系统管理，不应写入提交信息或普通变量。
