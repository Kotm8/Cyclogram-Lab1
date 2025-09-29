from fastapi import FastAPI
from pydantic import BaseModel
from typing import List, Optional
import copy
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # or ["http://localhost:3000"]
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
class Task:
    def __init__(self, id, length, cacheBool, busBool):
        self.id = id
        self.taskLength = length
        self.isCache = cacheBool
        self.useBus = busBool
        self.status = "queued"      
        self.busIndex = None 
        
class TaskInCache:
    def __init__(self, Task, timeLeftinCache):
        self.Task = Task
        self.timeLeftinCache = timeLeftinCache

class TaskView(BaseModel):
    id: int
    status: str
    taskLength: int
    isCache: bool
    useBus: bool
    busIndex: Optional[int] = None
    decoded_at: Optional[int] = None
    
class CacheView(BaseModel):
    task: TaskView
    time_left: int
    
class Tick(BaseModel):
    id: int
    buses: List[TaskView] 
    cache: Optional[CacheView] = None

class Cyclogram(BaseModel):
    ticks: List[Tick]


BUS_COUNT = 2

buses = [[] for _ in range(BUS_COUNT)]
busesQueue = [[] for _ in range(BUS_COUNT)]
cacheController = []
cacheQueue = []

ramTiming = [3,1,1,1]

CPU_MHz = 1000
SB_MHz = 400

#mult = round(CPU_MHz/SB_MHz)
mult = 2
clock = 0

isBusUsed = False
wasBusFreed = False
BaseQueue = [
    Task(1, 1, True,  True),
    Task(2, 2, False, False),  
    Task(3, 1, True,  True),
    Task(4, 2, True,  False),
    Task(5, 1, True,  True),
    Task(6, 2, False,  True),
    Task(7, 1, False, False),  
    Task(8, 2, True,  False),
    Task(9, 1, True,  True),
    Task(10, 1, False,  False),
    Task(11, 2, True,  True),
    Task(12, 1, True,  False),
]
mainQueue = copy.deepcopy(BaseQueue)
def NewTask():
    global mainQueue
    for i in range(len(buses)):
        
        if buses[i] and buses[i][-1].status in ("decoding", "executing", "delayed"):
            continue
        
        if busesQueue[i]:
            next_task = busesQueue[i].pop(0)
            next_task.busIndex = i
        else:
            if not mainQueue:
                continue
            next_task = mainQueue.pop(0)
            next_task.busIndex = i
            if not next_task.isCache:
                cacheQueue.append(next_task)
                print(f"Bus {i+1}: Task {next_task.id} sent to cache queue")
                NewTaskOnlyForBus(i)
                continue
            
        next_task.status = "decoding"
        next_task.decoded_at = clock              
        buses[i].append(next_task)
    
def NewTaskOnlyForBus(busIndex):
    if buses[busIndex] and buses[busIndex][-1].status in ("decoding", "executing", "delayed"):
        return
    
    if busesQueue[busIndex]:
        next_task = busesQueue[busIndex].pop(0)
        next_task.busIndex = busIndex
    else:
        if not mainQueue:
            return
        next_task = mainQueue.pop(0)
        next_task.busIndex = busIndex
        if not next_task.isCache:
            cacheQueue.append(next_task)
            print(f"Bus {busIndex+1}: Task {next_task.id} sent to cache queue")
            NewTaskOnlyForBus(busIndex)
            return
        
    next_task.status = "decoding"
    next_task.decoded_at = clock              
    buses[busIndex].append(next_task)

def DoDecodedTasks():
    global isBusUsed
    global wasBusFreed
    for i in range(len(buses)):
        if not buses[i]:
            continue
        last = buses[i][-1]

        if last.status == "decoding":
            if getattr(last, "decoded_at", -1) < clock:
                last.status = "executing"
                if last.useBus:
                    last.taskLength *= mult
                    if isBusUsed:
                        last.status = "delayed"
                        print(f"Bus {i+1}: Task {last.id} delayed (bus busy)")
                    else:
                        if (checkIfPriority(i)):
                            isBusUsed = True
                            last.taskLength -= 1
                            print(f"Bus {i+1}: Executing Task {last.id}")
                        else:
                            last.status = "delayed"
                            print(f"Bus {i+1}: Task {last.id} delayed (lower priority)")
                else:
                    last.taskLength -= 1
                    if last.taskLength <= 0:
                        last.status = "done"
                    print(f"Bus {i+1}: Executing Task {last.id}")
            else:
                print(f"Bus {i+1}: Decoding Task {last.id}")
            buses[i].append(last)

        elif last.status == "delayed":
            if not isBusUsed:
                if (checkIfPriority(i)):
                    isBusUsed = True
                    last.status = "executing"
                    last.taskLength -= 1
                    print(f"Bus {i+1}: Executing Task {last.id}")
                else:
                    print(f"Bus {i+1}: Task {last.id} delayed (lower priority)")
            else:
                print(f"Bus {i+1}: Task {last.id} still delayed (bus busy)")
            buses[i].append(last)

        elif last.status == "executing":
            if last.useBus:
                last.taskLength -= 1
                if last.taskLength <= 0:
                    last.status = "done"
                    wasBusFreed = True
                else:
                    print(f"Bus {i+1}: Executing Task {last.id}")
                    
            else:
                last.taskLength -= 1
                if last.taskLength <= 0:
                    last.status = "done"
                else:
                    print(f"Bus {i+1}: Executing Task {last.id}")
            buses[i].append(last)
        elif last.status == "done":
            last.status = "finished"
            buses[i].append(last)
            
def checkIfPriority(busIndex):
    if (busIndex == len(buses)-1):
        return True
    for i in range(busIndex, len(buses)):
        last = buses[i][-1]
        if last.decoded_at < buses[busIndex][-1].decoded_at and last.status == "delayed" and buses[busIndex][-1].status == "delayed":
            return False
    return True

def CacheProgressor():
    global isBusUsed
    global wasBusFreed
    if cacheController and cacheController[-1] and cacheController[-1].timeLeftinCache > 0:
        current = cacheController[-1]
        current.timeLeftinCache -= 1
        if current.timeLeftinCache == 0:
            wasBusFreed = True
            t = current.Task
            t.isCache = True
            t.status = "queued"
            busesQueue[t.busIndex].insert(0, t)
            print(f"finished Caching Task{t.id} → queued with priority on bus {t.busIndex+1}")
            return
        print(f"Still getting cache for Task {current.Task.id}")
        return

    if cacheQueue and not isBusUsed:
        print(f"Started getting cache Task {cacheQueue[0].id}")
        cacheController.append(TaskInCache(cacheQueue.pop(0), ramTiming[0] * mult - 1))
        isBusUsed = True
        
        
def tick():
    global isBusUsed
    global wasBusFreed
    NewTask()
    DoDecodedTasks()
    CacheProgressor()
    if (wasBusFreed):
        isBusUsed = False
    wasBusFreed = False 
    
def work_remaining():
    if mainQueue:
        return True
    if any(bq for bq in busesQueue):
        return True
    if cacheQueue:
        return True
    if cacheController and cacheController[-1] and cacheController[-1].timeLeftinCache > 0:
        return True
    if any(bus and bus[-1].status in ("queued", "decoding", "executing", "delayed") for bus in buses):
        return True
    return False

#while work_remaining():
#    print(f"Tick {clock}")
#    tick()
#    clock += 1
#    if (wasBusFreed):
#        isBusUsed = False
#    wasBusFreed = False
def snapshot(clock: int) -> Tick:
    buses_views: List[TaskView] = []
    for lane in buses:
        if lane:
            t = lane[-1]
            buses_views.append(TaskView(
                id=t.id,
                status=t.status,
                taskLength=t.taskLength,
                isCache=t.isCache,
                useBus=t.useBus,
                busIndex=t.busIndex,
                decoded_at=getattr(t, "decoded_at", None)
            ))

    cache_view = None
    if cacheController and cacheController[-1]:
        c = cacheController[-1]
        cache_view = CacheView(
            task=TaskView(
                id=c.Task.id,
                status=c.Task.status,
                taskLength=c.Task.taskLength,
                isCache=c.Task.isCache,
                useBus=c.Task.useBus,
                busIndex=c.Task.busIndex,
                decoded_at=getattr(c.Task, "decoded_at", None)
            ),
            time_left=c.timeLeftinCache
        )

    return Tick(id=clock, buses=buses_views, cache=cache_view)

@app.get("/run", response_model=Cyclogram)
def run_all():
    global mainQueue
    global clock
    global BaseQueue
    clock = 0
    mainQueue = copy.deepcopy(BaseQueue)
    ticks: List[Tick] = []
    while work_remaining():
        tick()
        ticks.append(snapshot(clock))
        clock += 1
    return Cyclogram(ticks=ticks)