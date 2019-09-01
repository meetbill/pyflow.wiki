## pyflow


<!-- vim-markdown-toc GFM -->

* [整体流程](#整体流程)
    * [执行 Workflow](#执行-workflow)
        * [`self._initMessage()`](#self_initmessage)
    * [生成 dot 相关文件和脚本](#生成-dot-相关文件和脚本)
* [日志](#日志)

<!-- vim-markdown-toc -->

## 整体流程
```python
wflow.run()
--->pyflow.py::WorkflowRunner::run()
--->pyflow.py::WorkflowRunner::run() 执行 retval = self._runWorkflow(param)
```

`pyflow.py::WorkflowRunner::_runWorkflow()`

### 执行 Workflow
```python
def _runWorkflow(self, param) :
        #
        # Primary workflow logic when nothing goes wrong:
        #
        self._setupWorkflow(param)
        # 打印初始化信息
        self._initMessage()

        runStatus = RunningTaskStatus(self._tdag.isFinishedEvent)

        # start status update reporter:
        #
        # TODO: stop this thread at end of run
        #
        if(self.updateInterval > 0) :
            hb = threading.Thread(target=WorkflowRunner._runUpdate, args=(self, runStatus))
            hb.setDaemon(True)
            hb.setName("StatusUpdate-Thread")
            hb.start()

        # run workflow() function on a separate thread, using exactly
        # the same method we use for sub-workflows:
        #
        # TODO: move the master workflow further into the code path used by sub-workflows,
        # so that we aren't replicating polling and error handling code in this function:
        #
        trun = WorkflowTaskRunner(runStatus, "masterWorkflow", self, self._cdata().flowLog, None)
        trun.start()
        # can't join() because that blocks SIGINT
        ewaiter = ExpWaiter(1, 1.7, 15,runStatus.isComplete)

        def isWorkflowRunning() :
            """
            Return true so long as the primary workflow threads (TaskRunner and TaskManager)
            are still alive
            """
            return trun.isAlive() or ((self._tman is not None) and self._tman.isAlive())

        while isWorkflowRunning() :
            ewaiter.wait()

        if not runStatus.isComplete.isSet() :
            # if not complete then we don't know what happened, very bad!:
            runStatus.errorCode = 1
            runStatus.errorMessage = "Thread: '%s', has stopped without a traceable cause" % (trun.getName())

        self._flushFileWriters()

        return self._evalWorkflow(runStatus)
```

#### `self._initMessage()`

```
[2019-09-01T06:31:32.084488] [B000000119924S] [24428_1] [WorkflowRunner] Initiating pyFlow run
[2019-09-01T06:31:32.084869] [B000000119924S] [24428_1] [WorkflowRunner] pyFlowClientWorkflowClass: HelloWorkflow
[2019-09-01T06:31:32.085172] [B000000119924S] [24428_1] [WorkflowRunner] pyFlowVersion: unknown
[2019-09-01T06:31:32.085564] [B000000119924S] [24428_1] [WorkflowRunner] pythonVersion: 2.7.14.final.0
[2019-09-01T06:31:32.085922] [B000000119924S] [24428_1] [WorkflowRunner] WorkingDir: '/Users/meetbill/test/pyflow/pyflow'
[2019-09-01T06:31:32.086281] [B000000119924S] [24428_1] [WorkflowRunner] ProcessCmdLine: 'helloWorld.py'
[2019-09-01T06:31:32.086613] [B000000119924S] [24428_1] [WorkflowRunner] [RunParameters] mode: local
[2019-09-01T06:31:32.087006] [B000000119924S] [24428_1] [WorkflowRunner] [RunParameters] nCores: 1
[2019-09-01T06:31:32.087285] [B000000119924S] [24428_1] [WorkflowRunner] [RunParameters] memMb: 2048
[2019-09-01T06:31:32.087517] [B000000119924S] [24428_1] [WorkflowRunner] [RunParameters] dataDir: /Users/meetbill/test/pyflow/pyflow/pyflow.data
[2019-09-01T06:31:32.087760] [B000000119924S] [24428_1] [WorkflowRunner] [RunParameters] isDryRun: False
[2019-09-01T06:31:32.087847] [B000000119924S] [24428_1] [WorkflowRunner] [RunParameters] isContinue: False
[2019-09-01T06:31:32.087935] [B000000119924S] [24428_1] [WorkflowRunner] [RunParameters] isForceContinue: False
[2019-09-01T06:31:32.088223] [B000000119924S] [24428_1] [WorkflowRunner] [RunParameters] mailTo: ''
```
### 生成 dot 相关文件和脚本
```
pyflow.py::writeDotScript()

参数:
taskDotScriptFile: 生成 dot 脚本 
taskInfoFileName: DAG 相关信息
taskStateFileName: DAG 状态信息
workflowClassName: DAG 标题
```
## 日志

```
self._cdata().flowLog(msg, linePrefix=linePrefixOut, logState=logState)
> msg: 日志内容
> lineprefix: 日志前缀, 如 linePrefixOut = "[%s]" % (self._cdata().param.workflowClassName) 拿到 workflow ClassName
> logState: 日志等级，LogState.INFO
```
