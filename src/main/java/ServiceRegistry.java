import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;

import java.util.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;


public class ServiceRegistry implements Watcher {
    private final String zookeeperAddress;
    private ZooKeeper zooKeeper;
    private final int sessionTimeout;
    private final Map<String, String> services = new HashMap<>(); //Key = Service Name, Value = Service Address
    private static final String SERVICES_PATHING = "/services";

    public ServiceRegistry(String zookeeperAddress, int sessionTimeout){
        this.zookeeperAddress = zookeeperAddress;
        this.sessionTimeout = sessionTimeout;
    }

    public void connectToZookeeper() {
        //instantiates a Zookeeper client, creating a connection to the Zookeeper server
        try {
            this.zooKeeper = new ZooKeeper(zookeeperAddress, sessionTimeout, this);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    //Zookeeper Event Handler
    public void process(WatchedEvent event) {
        switch (event.getType()) {
            case None:
                //Connecting to Zookeeper Server
                if (event.getState() == Event.KeeperState.SyncConnected) {
                    System.out.println("Successfully connected to Zookeeper");
                    //Disconnecting from Zookeeper Server
                } else {
                    synchronized (zooKeeper) {
                        System.out.println("Disconnected from Zookeeper");
                        zooKeeper.notifyAll();
                    }
                }
                break;

            //Child Changes (Zookeeper Leader Lab NodeDeleted case):
            case NodeChildrenChanged, NodeDataChanged:
                registryUpdate();
        }
    }

    //Keep application running while waiting for Zookeeper events
    public void run(){
        try{
        synchronized (zooKeeper) {
            zooKeeper.wait();
        }} catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    public void close(){
        try {
        zooKeeper.close();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    //Starting, printing, and populating the registry
    public void initialise() {
        //Check whether /services exists
        try {
            Stat stat = zooKeeper.exists(SERVICES_PATHING, false);

            //if it does not exist, create it as persistent as it is not temporary
            if (stat == null) {
                zooKeeper.create(SERVICES_PATHING, new byte[]{},
                        ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            }
            registryUpdate();
        } catch (KeeperException | InterruptedException e){
            throw new RuntimeException(e);
        }
    }

    //Method to decouple updating the registry from initialise()
    public void registryUpdate() {
        //Get children of /services
        List<String> children = null;
        try {
            //install child watcher
            children = zooKeeper.getChildren(SERVICES_PATHING, this);
        } catch (KeeperException | InterruptedException e) {
            throw new RuntimeException(e);
        }
        Map<String, String> updatedMap = new HashMap<>();

        for (String child : children) {
            String childPath = SERVICES_PATHING + "/" + child;

            // retrieve childPath's data, decode it, then add child/address to services
            byte[] data = null;
            try {
                data = zooKeeper.getData(childPath, this, null);
            } catch (KeeperException | InterruptedException e) {
                throw new RuntimeException(e);
            }
            String address = new String(data, StandardCharsets.UTF_8);

            //Update the new map
            updatedMap.put(child, address);
        }

        //Update the hashMap
        synchronized (services) {
            services.clear();
            services.putAll(updatedMap);
            System.out.println("Services: " + services);
        }
    }

    public Map<String, String> getServices() {
        //Synchronized getter to match the synchronized writes
        synchronized (services){
            return new HashMap<>(services);
        }
    }

    //Create service within the cluster
    public void register(String serviceName, String serviceAddress){
        String znodePrefix = SERVICES_PATHING + "/" + serviceName;
        try {
            //Use emphemeral mode as it is a znode and used in tests file
            String znodeFullPath = zooKeeper.create(znodePrefix, serviceAddress.getBytes(StandardCharsets.UTF_8), ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
        } catch (KeeperException | InterruptedException e) {
            throw new RuntimeException(e);
        }

    }
}
