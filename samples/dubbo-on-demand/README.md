# Dubbo 按需订阅测试

本目录包含测试 Higress Dubbo 按需订阅功能的配置文件。

## 功能说明

按需订阅模式下，Higress 不会在启动时订阅 Zookeeper 上的所有 Dubbo 服务，而是只订阅被 Ingress 路由实际引用的服务。

## 测试环境

- Zookeeper: `zk1.dubbo.daily.idcvdian.com:2181`
- 测试服务: `com.vdian.ms.mock.HelloService` version `1.0.0`
- 测试地址: http://admin.dubbo.daily.vdian.net/#/test?service=com.vdian.ms.mock.HelloService&version=1.0.0

## 配置文件

1. `mcpbridge.yaml` - 配置 Zookeeper 注册中心连接
2. `http2rpc.yaml` - 配置 HTTP 到 Dubbo 的方法映射
3. `ingress.yaml` - 配置路由规则，指定 Dubbo 目标服务

## 测试步骤

### 1. 应用配置

```bash
kubectl apply -f mcpbridge.yaml
kubectl apply -f http2rpc.yaml
kubectl apply -f ingress.yaml
```

### 2. 验证服务订阅

查看 controller 日志，应该看到类似以下日志：

```
[OnDemand] Zookeeper watcher started in on-demand mode, skipping full subscription
[OnDemand] Found Dubbo destination in ingress higress-system/dubbo-hello-test: providers:com.vdian.ms.mock.HelloService:1.0.0:.zk-daily
[OnDemand] Subscribed to Dubbo service: providers:com.vdian.ms.mock.HelloService:1.0.0:
```

### 3. 测试 HTTP 转 Dubbo

```bash
curl -H "Host: dubbo.test.com" "http://localhost/hello?name=test"
```

### 4. 验证取消订阅

删除 Ingress 后，应该看到服务被取消订阅：

```bash
kubectl delete -f ingress.yaml
```

日志中应该出现：

```
[OnDemand] Unsubscribed from Dubbo service: providers:com.vdian.ms.mock.HelloService:1.0.0:
```

## 关键日志标识

- `[OnDemand]` - 按需订阅相关日志
- `[ServiceRefTracker]` - 服务引用追踪日志
- `[Reconciler]` - 协调器订阅/取消订阅日志
