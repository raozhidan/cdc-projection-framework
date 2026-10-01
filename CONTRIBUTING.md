# 贡献指南

感谢你对 CDC Projection 项目的关注！本文档将帮助你快速上手开发。

## 开发环境

### 环境要求

- **JDK**: 17+（推荐使用 [Eclipse Temurin](https://adoptium.net/)）
- **Maven**: 3.8+
- **IDE**: IntelliJ IDEA（推荐）或 Eclipse
- **Redis**: 6.0+（本地开发用）
- **MySQL**: 8.0+（测试用）

### 克隆项目

```bash
git clone https://github.com/your-org/cdc-projection.git
cd cdc-projection
```

### 导入 IDE

1. 打开 IntelliJ IDEA
2. 选择 `File -> Open`，选择项目根目录
3. 等待 Maven 依赖下载完成

### 本地构建

```bash
# 全量构建（含测试）
mvn clean install

# 仅编译（跳过测试）
mvn clean install -DskipTests

# 运行单个模块测试
mvn test -pl cdc-projection-core
```

## 项目结构

```
cdc-projection/
├── cdc-projection-core/        # 核心模块：SPI、协议、引擎
├── cdc-projection-starter/     # Spring Boot Starter
├── cdc-projection-verify/      # 验证与示例模块
├── docs/                       # 项目文档
└── pom.xml                     # 父 POM
```

## 开发规范

### 代码风格

- 遵循 Google Java Style Guide
- 使用 4 空格缩进，不使用 Tab
- 单行长度不超过 120 字符
- 使用 Lombok 简化样板代码

### 命名规范

| 类型 | 规范 | 示例 |
|------|------|------|
| 类名 | UpperCamelCase | `ProjectionWorker` |
| 方法名 | lowerCamelCase | `triggerScan()` |
| 常量 | UPPER_SNAKE_CASE | `ERROR_TECHNICAL` |
| 包名 | 全小写 | `pi.bullet.cdc.projection` |

### 提交规范

提交信息请遵循 [Conventional Commits](https://www.conventionalcommits.org/) 规范：

```
<type>(<scope>): <subject>

<body>

<footer>
```

**Type 类型**：

| 类型 | 说明 |
|------|------|
| `feat` | 新功能 |
| `fix` | 修复 Bug |
| `docs` | 文档更新 |
| `style` | 代码格式（不影响功能） |
| `refactor` | 重构 |
| `test` | 测试相关 |
| `chore` | 构建/工具相关 |

**示例**：

```
feat(core): 添加 ProjectionWorker 重试机制

- 支持配置最大重试次数
- 添加重试间隔指数退避

Closes #123
```

### 分支管理

- `main`: 稳定分支，只接受 PR 合入
- `develop`: 开发分支，功能开发基于此分支
- `feature/*`: 功能分支，命名格式 `feature/xxx`
- `fix/*`: 修复分支，命名格式 `fix/xxx`

## 提交 PR

### 流程

1. Fork 本仓库
2. 创建功能分支：`git checkout -b feature/your-feature`
3. 提交代码：遵循提交规范
4. 推送分支：`git push origin feature/your-feature`
5. 创建 Pull Request

### PR 要求

- 标题清晰描述改动内容
- 填写 PR 模板中的所有必要信息
- 确保 CI 通过
- 至少需要 1 位维护者 Review

### PR 检查清单

- [ ] 代码遵循项目规范
- [ ] 添加了必要的测试
- [ ] 更新了相关文档
- [ ] 本地测试通过
- [ ] 无敏感信息泄露

## 测试规范

### 单元测试

- 测试类命名：`{被测试类名}Test.java`
- 测试方法命名：`test{方法名}_{场景}_{预期结果}`
- 使用 JUnit 5 + AssertJ

```java
@Test
void triggerScan_withNullCode_shouldScanAll() {
    // given
    String projectionCode = null;
    
    // when
    projectionTrigger.triggerScan(projectionCode);
    
    // then
    then(projectionWorker).should().scanAll();
}
```

### 集成测试

- 放置在 `src/test/java` 目录
- 使用 `@SpringBootTest` 注解
- 测试数据库使用嵌入式或测试专用实例

## 问题反馈

- Bug 报告：请使用 GitHub Issues
- 功能建议：请使用 GitHub Discussions
- 安全问题：请参考 [SECURITY.md](./SECURITY.md)

## 行为准则

- 尊重每一位贡献者
- 接受建设性批评
- 关注对社区最有利的事情
- 对其他社区成员表示同理心

## 许可证

贡献的代码将采用与项目相同的 [Apache License 2.0](./LICENSE) 许可证。
