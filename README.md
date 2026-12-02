# pairwise-multisession-stream

## 领域

应用开发

## 主题

多会话并发生成竞争

## 说明

流式按会话隔离、停止按会话定位、状态按增量合并。

## 目录

- `ai/__init__.py`
- `ai/multistream.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_multistream.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
