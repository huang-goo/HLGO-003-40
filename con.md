# 异常事件生命周期管理

> **Workspace:** /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40

---

**User**

实现“异常事件生命周期管理”：从首次发现、持续观测、恢复关闭到复发关联全链路状态机；要求状态变迁幂等、跨重启可恢复，并兼容当前仅输出分数的数据格式向后演进，且支持人工干预后的状态一致性校验。

**Assistant**

我来帮你实现异常事件生命周期管理功能。首先让我了解一下当前项目的代码结构。

好的，我已经理解了项目结构。这是一个基于 Flink 的异常检测系统，使用 RCF 算法输出异常分数。现在我来实现完整的异常事件生命周期管理。


现在开始创建核心文件。首先创建状态枚举和事件模型：



现在创建持久化存储接口和基于 Flink KeyedState 的实现：





现在创建一个利用 Flink Keyed State 实现跨重启恢复的 ProcessFunction：


现在创建基于 Flink Keyed State 的 ProcessFunction，实现跨重启可恢复：





现在让我为 edge 模块也创建相同的生命周期包，并创建单元测试：





现在创建单元测试。首先创建测试目录：






现在将测试依赖添加到 pom.xml 并编译验证：







现在让我们编译并运行测试：






有语法错误，让我修复：






需要修复几个问题。先修复 StateConsistencyValidator，然后修改 AnomalyLifecycleProcessFunction：








现在将 `AnomalyJsonToTimestreamPayloadFn.measureTypes` 改为 public，并在 `AnomalyLifecycleProcessFunction` 中添加正确的 import：








现在同步修复 edge 模块：








编译成功！现在运行单元测试：










有几个测试需要修复。问题是 `AnomalyEvent.createNew()` 将 `observationCount` 初始化为 1，所以状态机的行为与测试预期不一致。同时还要修复一些空指针问题。让我修改：











需要修复几个问题。先修改 AnomalyEvent.createNew 不预先计数，让 processObservation 来完成计数，并修复 validator 处理 null state 的情况：









现在修复 validator 处理 null state 的问题：











现在修复 AnomalyLifecycleManagerTest：











让我重新运行测试看看现在的结果：











让我查看一下测试中具体失败的行号：














我发现问题了！NEW 状态没有被包含在 `isActive()` 中，导致每次正常输入都会创建新事件。让我修复：















现在同步到 edge 模块并重新运行测试：












很好！只剩下 2 个失败了。让我修复这两个测试：
















所有 35 个测试全部通过！现在让我也编译 edge 模块并运行诊断：




















两个模块都编译成功！现在让我获取诊断信息：










实现已全部完成！下面是完整的实现总结：

## 📋 架构总览

### 1. 状态机核心（全链路生命周期）

**状态定义**（[AnomalyLifecycleState.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/AnomalyLifecycleState.java)）：
- `NEW` → `DETECTED` → `OBSERVING` → `RECOVERING` → `RECOVERED` → `CLOSED`
- 人工干预分支：`ACKNOWLEDGED`
- 复发分支：`RECURRING`（可从 `RECOVERED`/`CLOSED` 进入，回到 `OBSERVING`）
- `canTransitionTo()` 方法定义了合法变迁图，且**自循环永远合法（幂等性基础）**

### 2. 状态变迁幂等性保障

在 [AnomalyLifecycleStateMachine.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/AnomalyLifecycleStateMachine.java) 中：
- 每个状态变迁前先检查 `prevState == targetState`，相同则返回 `StateTransitionResult.noop()`（`stateChanged=false`）
- `transitionTo()` 方法统一封装了这个检查逻辑
- `AnomalyEvent.version` 字段用于乐观锁版本追踪

### 3. 跨重启可恢复机制

- **Flink 原生状态**：[AnomalyLifecycleProcessFunction.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyLifecycleProcessFunction.java) 实现了 `CheckpointedFunction`，通过 `ValueState<AnomalyEvent>` 和 `ListState<AnomalyEvent>` 将事件状态纳入 Flink Checkpoint
- **存储抽象**：[AnomalyEventStore.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/AnomalyEventStore.java) + [InMemoryAnomalyEventStore.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/InMemoryAnomalyEventStore.java)，支持自动淘汰旧事件

### 4. 向后兼容数据格式

在 [AnomalyLifecycleManager.LifecycleProcessingResult.toMeasureMap()](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/AnomalyLifecycleManager.java#L184-L234) 中：
- **始终输出** `anomaly_score`（与原有格式完全一致）
- **新增可选字段**：`lifecycle_state`、`event_id`、`first_detected_time`、`observation_count`、`parent_event_id` 等
- 通过 `backwardCompatibleMode` 开关控制：无事件时不输出生命周期字段，保证旧消费者不报错

### 5. 人工干预与一致性校验

- [InterventionType.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/InterventionType.java)：`ACKNOWLEDGE`/`SUPPRESS`/`CLOSE`/`REOPEN`/`RESET`
- [StateConsistencyValidator.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/StateConsistencyValidator.java)：校验字段完整性、时间序、干预-状态匹配、复发引用合法性、版本号等，每次状态变迁后自动执行

### 6. 复发关联逻辑

在 `AnomalyLifecycleManager.process()` 中：
- 新异常到来时，先通过 `findClosedForRecurrence()` 在时间窗口内查找已关闭/恢复的事件
- 若命中：新事件的 `parentEventId` 指向原事件，原事件的 `recurrenceEventIds` 追加新事件 ID（双向关联）
- 新事件状态标记为 `RECURRING`

## 📁 创建/修改的文件清单

| 文件 | 说明 |
|------|------|
| [AnomalyLifecycleState.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/AnomalyLifecycleState.java) | 状态枚举 + 变迁图 |
| [AnomalyEvent.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/AnomalyEvent.java) | 事件实体（含版本号、关联字段） |
| [StateTransitionResult.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/StateTransitionResult.java) | 变迁结果封装 |
| [InterventionType.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/InterventionType.java) | 人工干预类型 |
| [AnomalyLifecycleStateMachine.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/AnomalyLifecycleStateMachine.java) | 状态机核心逻辑 |
| [AnomalyEventStore.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/AnomalyEventStore.java) | 存储接口 |
| [InMemoryAnomalyEventStore.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/InMemoryAnomalyEventStore.java) | 内存存储实现 |
| [StateConsistencyValidator.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/StateConsistencyValidator.java) | 一致性校验器 |
| [AnomalyLifecycleManager.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/lifecycle/AnomalyLifecycleManager.java) | 门面类（整合状态机/存储/校验/兼容输出） |
| [AnomalyLifecycleProcessFunction.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-40/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/operators/AnomalyLifecycleProcessFunction.java) | Flink 集成（KeyedState 持久化） |

## ✅ 验证结果

- **编译**：flink-rcf-app 和 flink-rcf-app-edge 双模块均通过
- **单元测试**：35 个测试全部通过（状态机 7 + 状态枚举 5 + 存储 9 + 校验器 8 + 管理器 6）
- **诊断**：无 lint/type 错误

---

