## pyflow


<!-- vim-markdown-toc GFM -->

* [1 整体流程](#1-整体流程)
    * [1.1 执行 Workflow](#11-执行-workflow)
        * [1.1.1 初始化信息 `self._initMessage()`](#111-初始化信息-self_initmessage)
        * [1.1.2 添加任务](#112-添加任务)
            * [执行任务](#执行任务)
            * [DAG](#dag)
    * [1.2 生成 dot 相关文件和脚本](#12-生成-dot-相关文件和脚本)
* [2 日志](#2-日志)
* [3 锁文件](#3-锁文件)

<!-- vim-markdown-toc -->

# 1 整体流程
```bash
wflow.run()
--->pyflow.py::WorkflowRunner::run()
------>retval = self._runWorkflow(param) (此处会打印 pyflow 版本，目录等信息)
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] Initiating pyFlow run
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] pyFlowClientWorkflowClass: HelloWorkflow
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] pyFlowVersion: v1.1.18-3-gaac143d
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] pythonVersion: 2.7.14.final.0
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] WorkingDir: '/Users/meetbill/test/pyflow/pyflow/demo/helloWorld'
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] ProcessCmdLine: 'helloWorld.py'
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] [RunParameters] mode: local
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] [RunParameters] nCores: 1
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] [RunParameters] memMb: 2048
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] [RunParameters] dataDir: /Users/meetbill/test/pyflow/pyflow/demo/helloWorld/pyflow.data
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] [RunParameters] isDryRun: False
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] [RunParameters] isContinue: False
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] [RunParameters] isForceContinue: False
[2019-09-03 09:25:23] [Meetbill_host] [5650_1] [WorkflowRunner] [RunParameters] mailTo: ''
--------->trun = WorkflowTaskRunner(runStatus, "masterWorkflow", self, self._cdata().flowLog, None);trun.start();启动一个线程执行
备注：以下日志因为是在线程中执行，所以可能和 TaskManager 等乱序
[2019-09-03 10:20:40] [Meetbill_host] [8218_1] [TaskRunner:masterWorkflow] Starting task specification for master workflow
[2019-09-03 10:20:40] [Meetbill_host] [8218_1] [WorkflowRunner] Adding command task 'easy_task1' to master workflow
[2019-09-03 10:20:40] [Meetbill_host] [8218_1] [TaskRunner:masterWorkflow] Finished task specification for master workflow
------------>self.workflow.workflow() 用户重写的方法
[2019-09-03 10:20:40] [Meetbill_host] [8218_1] [TaskManager] Launching command task: 'easy_task1' from master workflow
[2019-09-03 10:20:40] [Meetbill_host] [8218_1] [TaskRunner:easy_task1] Task initiated on local node
[2019-09-03 10:20:40] [Meetbill_host] [8218_1] [TaskManager] Completed command task: 'easy_task1' launched from master workflow
--------->self._flushFileWriters() // taskInfo & taskStatus 信息保存
--------->self._evalWorkflow(runStatus) // 会根据 runStatus 打印是否执行成功的信息
[2019-09-03 10:20:41] [Meetbill_host] [8218_1] [WorkflowRunner] Workflow successfully completed all tasks
[2019-09-03 10:20:41] [Meetbill_host] [8218_1] [WorkflowRunner] Elapsed time for full workflow: 1 sec
```

`pyflow.py::WorkflowRunner::_runWorkflow()`

## 1.1 执行 Workflow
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

### 1.1.1 初始化信息 `self._initMessage()`

```
[2019-09-01T06:31:32.084488] [Meetbill_host] [24428_1] [WorkflowRunner] Initiating pyFlow run
[2019-09-01T06:31:32.084869] [Meetbill_host] [24428_1] [WorkflowRunner] pyFlowClientWorkflowClass: HelloWorkflow
[2019-09-01T06:31:32.085172] [Meetbill_host] [24428_1] [WorkflowRunner] pyFlowVersion: unknown
[2019-09-01T06:31:32.085564] [Meetbill_host] [24428_1] [WorkflowRunner] pythonVersion: 2.7.14.final.0
[2019-09-01T06:31:32.085922] [Meetbill_host] [24428_1] [WorkflowRunner] WorkingDir: '/Users/meetbill/test/pyflow/pyflow'
[2019-09-01T06:31:32.086281] [Meetbill_host] [24428_1] [WorkflowRunner] ProcessCmdLine: 'helloWorld.py'
[2019-09-01T06:31:32.086613] [Meetbill_host] [24428_1] [WorkflowRunner] [RunParameters] mode: local
[2019-09-01T06:31:32.087006] [Meetbill_host] [24428_1] [WorkflowRunner] [RunParameters] nCores: 1
[2019-09-01T06:31:32.087285] [Meetbill_host] [24428_1] [WorkflowRunner] [RunParameters] memMb: 2048
[2019-09-01T06:31:32.087517] [Meetbill_host] [24428_1] [WorkflowRunner] [RunParameters] dataDir: /Users/meetbill/test/pyflow/pyflow/pyflow.data
[2019-09-01T06:31:32.087760] [Meetbill_host] [24428_1] [WorkflowRunner] [RunParameters] isDryRun: False
[2019-09-01T06:31:32.087847] [Meetbill_host] [24428_1] [WorkflowRunner] [RunParameters] isContinue: False
[2019-09-01T06:31:32.087935] [Meetbill_host] [24428_1] [WorkflowRunner] [RunParameters] isForceContinue: False
[2019-09-01T06:31:32.088223] [Meetbill_host] [24428_1] [WorkflowRunner] [RunParameters] mailTo: ''
```
### 1.1.2 添加任务

如下例子
```
import os.path
import sys

scriptDir=os.path.abspath(os.path.dirname(__file__))

from pyflow import pyflow
JobDir=os.path.join(scriptDir,"tasks")
test_job = os.path.join(JobDir,"run.py")

class HelloWorkflow(pyflow.WorkflowRunner) :

    # a workflow is defined by overloading the WorkflowRunner.workflow() method:
    #
    def workflow(self) :

        #
        # The output for this task will be written to the file helloWorld.out.txt
        #
        self.addTask("easy_task1", test_job+" hello meetbill")
        # 下面的这个是个失败任务 
        self.addTask("easy_task2", test_job,dependencies="easy_task1")

wflow = HelloWorkflow()

retval = wflow.run()

sys.exit(retval)
```

#### 执行任务
self.addTask() 的第一个参数为 task 名，第二个参数为执行的命令(可以是 shell 脚本，python 脚本)，需要有可执行权限

#### DAG
默认为并行的任务,即
```
self.addTask("easy_task1", test_job+" hello meetbill")
# 下面的这个是个失败任务 
self.addTask("easy_task2", test_job)

# 状态图
      /--> easy_task1 --\
begin                    --->end
      \--> easy_task2 --/
```

通过 dependencies 设置依赖

```
self.addTask("easy_task1", test_job+" hello meetbill")
# 下面的这个是个失败任务 
self.addTask("easy_task2", test_job,dependencies="easy_task1")

# 状态图
begin ---> easy_task1 ---> easy_task2 ---> end
```
## 1.2 生成 dot 相关文件和脚本
```
pyflow.py::writeDotScript()

参数:
taskDotScriptFile: 生成 dot 脚本 
taskInfoFileName: DAG 相关信息
taskStateFileName: DAG 状态信息
workflowClassName: DAG 标题
```
# 2 日志
```
self._cdata().flowLog(msg, linePrefix=linePrefixOut, logState=logState)
> msg: 日志内容
> lineprefix: 日志前缀, 如 linePrefixOut = "[%s]" % (self._cdata().param.workflowClassName) 拿到 workflow ClassName
> logState: 日志等级，LogState.INFO
```
# 3 锁文件

pyflow 默认不能同时执行多个工作流，当工作流执行时会生成如下文件
```
pyflow.data/active_pyflow_process.txt
```
当 pyflow 同时执行任务时会提示如下失败
```
[2019-09-03 09:02:06] [Meetbill_host] [4497_0] [WorkflowRunner] [ERROR] Can't initialize pyflow run because the data directory appears to be in use by another process.
[2019-09-03 09:02:06] [Meetbill_host] [4497_0] [WorkflowRunner] [ERROR] 	Data directory: '/Users/meetbill/test/pyflow/pyflow/demo/subWorkflow/pyflow.data'
[2019-09-03 09:02:06] [Meetbill_host] [4497_0] [WorkflowRunner] [ERROR] 	It is possible that a previous process was abruptly interrupted and did not clean up properly. To determine if this is
[2019-09-03 09:02:06] [Meetbill_host] [4497_0] [WorkflowRunner] [ERROR] 	the case, please refer to the file '/Users/meetbill/test/pyflow/pyflow/demo/subWorkflow/pyflow.data/active_pyflow_process.txt'
[2019-09-03 09:02:06] [Meetbill_host] [4497_0] [WorkflowRunner] [ERROR] 	If this file refers to a non-running process, delete the file and relaunch pyflow,
[2019-09-03 09:02:06] [Meetbill_host] [4497_0] [WorkflowRunner] [ERROR] 	otherwise, specify a new data directory. At the API-level this can be done with the dataDirRoot option.
```
锁文件内容如下：
```

This file provides details of the pyflow instance currently using this data directory.
During normal pyflow run termination (due to job completion, error, SIGINT, etc...),
this file should be deleted. If this file is present it should mean either:
(1) the data directory is still in use by a running workflow
(2) a sudden job failure occurred that prevented normal run termination

The associated pyflow job details are as follows:

pyFlowClientWorkflowClass:	SimpleWorkflow
pyFlowVersion:	v1.1.18-3-gaac143d
pythonVersion:	2.7.14.final.0
Runid:	4617_0
RunStartTime:	2019-09-03 09:03:51 UTC
NotificationTime:	2019-09-03 09:03:51 UTC
HostName:	Meetbill_host
WorkingDir:	/Users/meetbill/test/pyflow/pyflow/demo/subWorkflow
DataDir:	/Users/meetbill/test/pyflow/pyflow/demo/subWorkflow/pyflow.data
ProcessCmdLine:	'subWorkflow.py'
```


