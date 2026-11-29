import time
import os
import etcd3
import requests
import json
import subprocess
from requests.exceptions import HTTPError
from datetime import datetime, timezone

def main():
    while True:
        failedNs = updateNsStatus()
        client.put(f"/{config['nodeId']}/heartbeat", str(int(time.time()))) # update heartbeat
        client.put(f"/2/heartbeat", str(int(time.time()))) # fake update heartbeat for test
        client.put(f"/3/heartbeat", str(int(time.time()))) # fake update heartbeat  for test
        if config["quorum"] > 1:
            isQuorum, leader = checkQuorum()
            if isQuorum and (config["nodeId"] == leader) and failedNs:
                failover(failedNs)
        else:
            failover(failedNs)
            time.sleep(config["checkInterval"])
        break

# Check namespaces via HTTP api and updates statuses in etcd
def updateNsStatus():
    # failedNs = []
    # for namespace in config["temporalNamespaces"]:
    #     host = getActiveHost(namespace)
    #     status = getHostStatus(host, namespace)
    #     if status == "OK":
    #         ts = str(int(time.time()))
    #     if status == "ERROR":
    #         failedNs.append({'name': namespace, 'host': host})
    #         last_check = json.loads(client.get(f"/{config['nodeId']}/ns/{namespace}")[0].decode())
    #         if last_check["status"] == "OK":
    #             ts = str(int(time.time()))
    #         if last_check["status"] == "ERROR":
    #             ts = last_check["ts"]
    #     client.put(f"/{config['nodeId']}/ns/{namespace}", json.dumps({'status': status, 'ts': ts}))
    # return failedNs
    return [{'name': 'acl-orchestrator', 'host': 'trs-etdrepo-temporal-api-preprod.stage.scdp.lmru.tech'}]

def checkQuorum():
    liveNodes = [config["nodeId"]]
    failedNodes = []
    peers = config["allNodesIds"] - {config["nodeId"]}
    for peer in peers: # get last heartbeat ts from all nodes without self
        lastHeartbeat = int(client.get(f"/{peer}/heartbeat")[0].decode())
        if (int(time.time()) - lastHeartbeat) < config["nodeTimeout"]:
            liveNodes.append(peer)
        else: # if last heartbeat expired
            failedNodes.append(peer)
            print(f"Peer {peer} failed (heartbeat expired). Last heartbeat received at: {datetime.fromtimestamp(lastHeartbeat, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")

    if len(liveNodes) >= config["quorum"]:  # if quorum 
        leader = int(client.get('/leader')[0].decode())
        if leader in failedNodes:
            print(f"Leader {leader} failed heartbeat")
            leader = electNewLeader(liveNodes)
        return (True, leader)
    else:
        print(f"No quorum. Live nodes: {liveNodes}")
        return (False, None)

def failover(namespaces):
    for namespace in namespaces:
        failedHost = namespace["host"]
        candidateHosts = config["temporalHosts"] # - {failedHost}
        if candidateHosts:
            for host in candidateHosts:
                if getHostStatus(host, namespace["name"]) == "OK":
                    failoverNs(namespace["name"], host)
                    break
        else:
            print("No candidate hosts for failover found, cancel failover")

# Failover namespace to live host
def failoverNs(namespace, newHost):
    last_ts = json.loads(client.get(f"/{config['nodeId']}/ns/{namespace}")[0].decode())["ts"]
    if (int(time.time()) - int(last_ts)) > config["gracePeriod"]:
        if (config["dryRun"] == 1):
            print(f"DRY RUN failover {namespace} to host {newHost}")
            return True
        else:
            #cmd = ["temporal", "operator", "namespace", "update", "--address", f"{newHost}:7233", "--namespace", namespace, "--active-cluster",  clusterMeta['names'][newHost]]
            cmd = ["temporal", "--version"]
            #print(cmd)
            try:
                result = subprocess.run(
                    cmd,
                    capture_output=True,  # Перехватываем stdout и stderr
                    text=True,  # Возвращаем вывод как строки, а не байты
                    check=True,  # Выбросит CalledProcessError, если код возврата != 0
                    timeout=10,  # Таймаут на случай, если кластер зависнет
                )
                print(f"Failover {namespace} to host {newHost} success:\n {result.stdout.strip()}")
                return True
            except subprocess.CalledProcessError as e:
                print(f"Error (code {e.returncode}): {e.stderr.strip()}")
            except subprocess.TimeoutExpired:
                print("Timeoit on failover execution")
            except FileNotFoundError:
                print("temporal cli not found")            
            return False

# New leader - minimal node_id from live nodes
def electNewLeader(liveNodes):
    new = min(liveNodes)
    if config["nodeId"] == new: # only leader writes to etcd
        client.put('/leader', str(new))
        print(f"New leader {new} elected from {liveNodes}")
    return(new)

def getConfig():
    result = {}
    result["temporalHosts"] = {i.strip() for i in os.getenv("TEMPORAL_HOSTS", "temporal-frontend").split(",")}
    result["temporalNamespaces"] = [i.strip() for i in os.getenv("TEMPORAL_NAMESPACES", "default").split(",")]
    result["temporalHttpApiProto"] = os.getenv("TEMPORAL_HTTP_API_PROTO", "http")
    result["temporalHttpApiUrl"] = os.getenv("TEMPORAL_HTTP_API_URL", "http://temporal-proxy:7243")
    result["nodeId"] = int(os.getenv("NODE_ID", "1"))
    result["nodeTimeout"] = int(os.getenv("NODE_TIMEOUT_SECONDS", "30")) # время после которого нода считается мертвой
    result["allNodesIds"] = {int(i.strip()) for i in os.getenv("ALL_NODE_IDS", "1,2,3").split(",")}
    result["etcdHost"] = os.getenv("ETCD_HOST", "temporal-etcd-a")
    result["gracePeriod"] = int(os.getenv("GRACE_PERIOD_SECONDS", "60"))
    result["quorum"] = int(os.getenv("QUORUM", "2"))
    result["dryRun"] = int(os.getenv("DRY_RUN", "0"))
    result["checkInterval"] = int(os.getenv("CHECK_INTERVAL_CECONDS", "5"))
    return result

def getClusterMeta():
    result = {'names': {}, 'hosts': {}}
    for h in config["temporalHosts"]:
        data = requests.get(f"{config['temporalHttpApiProto']}://{h}/api/v1/cluster-info").json()
        result["hosts"][data["clusterName"]] = h
        result["names"][h] = data["clusterName"]
    return result

def initLeader(): # Первоначальная установка лидера (кто первый успел)
    client.transaction(
        compare=[client.transactions.version('/leader') == 0],
        success=[client.transactions.put('/leader', str(config['nodeId']))],
        failure=[],
    )

def getActiveHost(namespace):
    data = requests.get(f"{config['temporalHttpApiUrl']}/api/v1/namespaces/{namespace}").json()
    return clusterMeta["hosts"][data["replicationConfig"]["activeClusterName"]]

def getHostStatus(host, namespace):
    try:
        r = requests.get(f"{config['temporalHttpApiProto']}://{host}/api/v1/namespaces/{namespace}", timeout=3)
        if r.status_code != 200:
            raise HTTPError("Check active host failed", response=r)
    except requests.exceptions.RequestException as e:
        print(f"Check active host {host} failed for {namespace} namespace")
        return "ERROR"
    return "OK"

if __name__ == "__main__":
    config = getConfig()
    clusterMeta = getClusterMeta()
    client = etcd3.client(host=config["etcdHost"], port=2379)
    initLeader()
    main()
    print(json.loads(client.get('/1/ns/acl-orchestrator')[0].decode()))
    #value = client.get('/leader')[0].decode()
    #print(value)
