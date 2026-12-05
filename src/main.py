import time
import os
import etcd3
import requests
import json
import signal
import subprocess
import sys
import threading
import logging
import uvicorn
from requests.exceptions import HTTPError
from datetime import datetime, timezone
from fastapi import FastAPI
from fastapi.responses import JSONResponse

log = logging.getLogger(__name__)
stop = threading.Event()
failed = threading.Event()
state = {"last_ok": None}
app = FastAPI()

def getConfig():
    return {
        "temporalNamespaces": [i.strip() for i in os.getenv("TEMPORAL_NAMESPACES", "default").split(",")],  # comma separated list
        "temporalClusterMeta": json.loads(os.getenv("TEMPORAL_CLUSTER_META", "{}")),    # example '{"active": "temporal-frontend", "temporal-b": "temporal-b-frontend"}'    
        "temporalHttpApiProto": os.getenv("TEMPORAL_HTTP_API_PROTO", "http"),
        "temporalHttpApiProxyUrl": os.getenv("TEMPORAL_HTTP_API_PROXY_URL", "http://temporal-haproxy:7243"), # load balancer url!
        "temporalHttpApiPort": os.getenv("TEMPORAL_HTTP_API_PORT", "7243"),
        "temporalGrpcPort": os.getenv("TEMPORAL_GRPC_PORT", "7233"),
        "nodeId": int(os.getenv("NODE_ID", "")),    # number
        "nodeTimeout": int(os.getenv("NODE_TIMEOUT_SECONDS", "20")), # time after which a failover node is considered dead
        "allNodesIds": {int(i.strip()) for i in os.getenv("ALL_NODE_IDS", "1,2,3").split(",")},
        "etcdHost": os.getenv("ETCD_HOST", "temporal-haproxy"),
        "etcdPort": os.getenv("ETCD_PORT", "2379"),
        "quorum": int(os.getenv("QUORUM", "2")),
        "checkInterval": int(os.getenv("CHECK_INTERVAL_SECONDS", "5")),
        "requestTimeout": int(os.getenv("REQUEST_TIMEOUT_SECONDS", "3")), # timeout for requests to temporal and etcd
        "logHeartbeatInterval": int(os.getenv("LOG_HEARTBEAT_INTERVAL_SECONDS", "300")),
        "failedFailoverRetryInterval": int(os.getenv("FAILOVER_RETRY_INTERVAL_SECONDS", "300")), # retry failed failover attempt after this
        "dryRun": int(os.getenv("FAILOVER_DRY_RUN", "0")),
        "accessLogs": os.getenv("FAILOVER_ACCESS_LOGS_ENABLED", "0") == "1",
        "gracePeriod": int(os.getenv("FAILOVER_GRACE_PERIOD_SECONDS", "60")) # time to wait before failover attempt
    }

def onSigterm(signum, frame):
    stop.set()

def main():
    signal.signal(signal.SIGTERM, onSigterm) 
    t = threading.Thread(target=worker, name="worker")
    t.start()
    try:
        uvicorn.run(app, host="0.0.0.0", port=8080, access_log=config["accessLogs"])
    finally:
        stop.set()
        t.join(timeout=30)
    if failed.is_set():
        sys.exit(1)

def worker():
    try:
        lastHeartbeatLogTime = time.monotonic()
        while not stop.is_set():
            failedNs = updateNsStatus()
            client.put(f"/{config['nodeId']}/heartbeat", str(int(time.time()))) # update node heartbeat
            if config["quorum"] > 1:
                liveNodes, leader = checkQuorum()
                if len(liveNodes) >= config["quorum"] and config["nodeId"] == leader:
                    failedNsApproved = askPeers(failedNs, liveNodes)
                    failover(failedNsApproved)
            else:
                leader = 1    
                failover(failedNs)
            lastHeartbeatLogTime = logHeartBeat(lastHeartbeatLogTime, leader)
            state["last_ok"] = time.time()
            stop.wait(config["checkInterval"])
        log.info("Worker stopped.")
    except BaseException:
        log.exception("worker crashed")
        failed.set()
        os.kill(os.getpid(), signal.SIGTERM)         

def logHeartBeat(logTime, leader):
    now = time.monotonic()
    if now - logTime >= config["logHeartbeatInterval"]:
        log.info(f"I'm alive. My ID: {config['nodeId']}. Leader ID: {leader}")
        return now
    return logTime

# Check namespaces via HTTP api and updates statuses in etcd
def updateNsStatus():
    failedNs = []
    for namespace in config["temporalNamespaces"]:
        host = getActiveHost(namespace)
        if host in ("ERROR", "NOT_FOUND"):
            log.warning(f"Skip namespace {namespace}")
            continue
        status = getHostStatus(host, namespace)
        if status == "OK":
            ts = str(int(time.time()))
        if status == "ERROR":
            failedNs.append({'name': namespace, 'host': host})
            last_check = json.loads(client.get(f"/{config['nodeId']}/ns/{namespace}")[0].decode())
            if last_check["status"] == "OK":
                ts = str(int(time.time()))
            if last_check["status"] == "ERROR":
                ts = last_check["ts"]
        client.put(f"/{config['nodeId']}/ns/{namespace}", json.dumps({'status': status, 'ts': ts}))
    return failedNs

def checkQuorum():
    liveNodes = [config["nodeId"]]
    failedNodes = []
    peers = config["allNodesIds"] - {config["nodeId"]}
    for peer in peers: # get last heartbeat ts from all nodes without self
        lastHeartbeat = int(client.get(f"/{peer}/heartbeat")[0] or 0)
        if lastHeartbeat == 0:
            log.warning(f"Peer {peer} heartbeat is not initialized")
            failedNodes.append(peer)
            continue
        if (int(time.time()) - lastHeartbeat) < config["nodeTimeout"]:
            liveNodes.append(peer)
        else: # if last heartbeat expired
            failedNodes.append(peer)
            log.warning(f"Peer {peer} failed (heartbeat expired). Last heartbeat received at: {datetime.fromtimestamp(lastHeartbeat, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")

    if len(liveNodes) >= config["quorum"]:  # if quorum 
        leader = getLeader()
        if leader in failedNodes:
            log.warning(f"Leader {leader} failed heartbeat")
            leader = electNewLeader(liveNodes)
        return (liveNodes, leader)
    else:
        log.error(f"No quorum. Live nodes: {liveNodes}")
        return (liveNodes, None)

# Get approve from quorum nodes
def askPeers(namespaces, nodes):
    peers = [n for n in nodes if n != config["nodeId"]]
    failedNs = []
    for ns in namespaces:
        log.info(f"Will ask other nodes for status of namespace {ns['name']}")
        votes = 0
        for peer in peers:
            nsStatus = json.loads(client.get(f"/{peer}/ns/{ns['name']}")[0].decode())["status"]
            if nsStatus == "ERROR":
                log.info(f"Node {peer} votes for namespace {ns['name']} failover")
                votes += 1
        if votes >= config['quorum']:
            log.info(f"Namespace {ns['name']} failover approved")
            failedNs.append(ns)
    return failedNs

def failover(namespaces):
    for namespace in namespaces:
        lastFailoverFail = int(client.get(f"/failover/fails/{namespace['name']}")[0] or 0)
        runningFailoverTargetHost = (client.get(f"/failover/running/{namespace['name']}")[0] or b"0").decode()
        if runningFailoverTargetHost != "0": # skip already running failover
            log.info(f"Failover of {namespace} to host {runningFailoverTargetHost} still running. Skip retry")
            continue
        if lastFailoverFail > 0: # Retry failed failovers after interval
            if (int(time.time()) - lastFailoverFail) < config["failedFailoverRetryInterval"]:
                log.info(f"Will skip failover {namespace['name']} due to retry interval")
                continue
        failedStatusCount = 0
        failedHost = namespace["host"]
        candidateHosts = set(clusterMeta["names"]) - {failedHost}
        if candidateHosts:
            for host in candidateHosts:
                if getHostStatus(host, namespace["name"]) == "OK":
                    failoverNs(namespace["name"], host)
                    break
                else:
                    failedStatusCount +=1
                    log.warning(f"Host {host} failed HTTP check for {namespace}")
            if failedStatusCount == len(candidateHosts):
                log.error(f"All candidate hosts for {namespace} failed HTTP check")
        else:
            log.error(f"No candidate hosts for {namespace} failover found, cancel failover")

# Failover namespace to live host
def failoverNs(namespace, newHost):
    last_ts = json.loads(client.get(f"/{config['nodeId']}/ns/{namespace}")[0].decode())["ts"]
    if (int(time.time()) - int(last_ts)) > config["gracePeriod"]:
        if (config["dryRun"] == 1):
            client.put(f"/failover/fails/{namespace}", str(int(time.time()))) # FOR TEST!        
            log.info(f"DRY RUN failover {namespace} to host {newHost}")
            return True
        else:
            cmd = ["temporal", "operator", "namespace", "update", "--address", f"{newHost}:{config['temporalGrpcPort']}", "--namespace", namespace, "--active-cluster",  clusterMeta['names'][newHost]]
            try:
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    check=True,
                    timeout=8,
                )
                log.info(f"Failover {namespace} to host {newHost} success:\n {result.stdout.strip()}")
                client.put(f"/failover/fails/{namespace}", "0")
                client.put(f"/failover/running/{namespace}", newHost)
                return True
            except subprocess.CalledProcessError as e:
                log.error(f"Error (code {e.returncode}): {e.stderr.strip()}")
            except subprocess.TimeoutExpired:
                log.error("Timeout on failover execution")
            except FileNotFoundError:
                log.error("temporal cli not found, exiting")
                sys.exit(1)
            client.put(f"/failover/fails/{namespace}", str(int(time.time())))
            return False

# New leader - minimal node_id from live nodes
def electNewLeader(liveNodes):
    leader = min(liveNodes)
    if config["nodeId"] == leader: # only leader writes to etcd
        client.put('/leader', str(leader))
        log.info(f"New leader {leader} elected from {liveNodes}")
    return leader

def getClusterMeta():
    result = {'names': {}, 'hosts': {}}
    for id, host in config["temporalClusterMeta"].items():
        result["hosts"][id] = host
        result["names"][host] = id
    return result

def initLeader(): # Первоначальная установка лидера (кто первый успел)
    client.transaction(
        compare=[client.transactions.version('/leader') == 0],
        success=[client.transactions.put('/leader', str(config['nodeId']))],
        failure=[],
    )

def getLeader():
    return int(client.get('/leader')[0].decode())

def getActiveHost(namespace):
    for _ in range(2): # 1 retry
        try:
            r = requests.get(f"{config['temporalHttpApiProxyUrl']}/api/v1/namespaces/{namespace}", timeout=config["requestTimeout"])
            if r.status_code == 404:
                log.warning(f"Namespace {namespace} not found")
                return "NOT_FOUND"
            else:
                r.raise_for_status()
                data = r.json()
                activeHost = clusterMeta["hosts"][data["replicationConfig"]["activeClusterName"]]
                leader = getLeader()
                if leader == config["nodeId"]:
                    runningFailoverTargetHost = (client.get(f"/failover/running/{namespace}")[0] or b"0").decode() # if failover running for namespace
                    if activeHost == runningFailoverTargetHost: # if failover completed
                        client.put(f"/failover/running/{namespace}", "0")
                        log.info(f"Failover of {namespace} to host {runningFailoverTargetHost} completed")
                return clusterMeta["hosts"][data["replicationConfig"]["activeClusterName"]]
        except requests.RequestException as e:
            log.warning(f"Cannot get namespace {namespace} data from http api. Error: {e}")
            continue
    return "ERROR"

def getHostStatus(host, namespace):
    try:
        r = requests.get(f"{config['temporalHttpApiProto']}://{host}:{config['temporalHttpApiPort']}/api/v1/namespaces/{namespace}", timeout=config["requestTimeout"])
        if r.status_code != 200:
            raise HTTPError("Check active host failed", response=r)
    except requests.exceptions.RequestException as e:
        log.info(f"Check host {host} failed for {namespace}")
        return "ERROR"
    return "OK"

@app.get("/healthz")
def healthz():
    last = state["last_ok"]
    if failed.is_set() or last is None or time.time() - last > 60:
        return JSONResponse({"status": "stale", "last_ok": last}, status_code=503)
    return {"status": "ok", "last_ok": last}

if __name__ == "__main__":
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    config = getConfig()
    clusterMeta = getClusterMeta()
    client = etcd3.client(host=config["etcdHost"], port=config["etcdPort"], timeout=config["requestTimeout"])
    initLeader()
    log.info(f"Started. My ID: {config['nodeId']}. Leader ID: {getLeader()}")
    main()
