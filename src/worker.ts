interface SensorNode {
  id: string;
  type: string;
  location: { x: number; y: number };
  status: 'active' | 'inactive' | 'error';
  lastSeen: number;
  neighbors: string[];
  metrics: Record<string, number>;
}

interface SensorData {
  nodeId: string;
  timestamp: number;
  readings: Record<string, number>;
}

interface Subscription {
  id: string;
  topic: string;
  callback: string;
  filters: Record<string, any>;
}

class SensorMesh {
  private nodes: Map<string, SensorNode> = new Map();
  private subscriptions: Map<string, Subscription> = new Map();
  private dataFlows: Map<string, SensorData[]> = new Map();
  private meshTopology: Map<string, string[]> = new Map();

  constructor() {
    this.initializeMesh();
  }

  private initializeMesh(): void {
    this.nodes.set("gateway-1", {
      id: "gateway-1",
      type: "gateway",
      location: { x: 0, y: 0 },
      status: "active",
      lastSeen: Date.now(),
      neighbors: ["sensor-1", "sensor-2"],
      metrics: { uptime: 100, latency: 5 }
    });
  }

  discoverNodes(): SensorNode[] {
    const discovered: SensorNode[] = [];
    this.nodes.forEach(node => {
      if (node.status === "active" && Date.now() - node.lastSeen < 30000) {
        discovered.push(node);
      }
    });
    return discovered;
  }

  processSensorData(data: SensorData): void {
    if (!this.dataFlows.has(data.nodeId)) {
      this.dataFlows.set(data.nodeId, []);
    }
    this.dataFlows.get(data.nodeId)!.push(data);
    
    this.subscriptions.forEach(sub => {
      if (this.matchesTopic(sub.topic, data.nodeId)) {
        this.triggerCallback(sub, data);
      }
    });
  }

  private matchesTopic(pattern: string, nodeId: string): boolean {
    return pattern === "sensors/#" || pattern === `sensors/${nodeId}`;
  }

  private triggerCallback(sub: Subscription, data: SensorData): void {
    const filteredData = this.applyFilters(data, sub.filters);
    if (Object.keys(filteredData.readings).length > 0) {
      fetch(sub.callback, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(filteredData)
      });
    }
  }

  private applyFilters(data: SensorData, filters: Record<string, any>): SensorData {
    const filteredReadings: Record<string, number> = {};
    Object.entries(data.readings).forEach(([key, value]) => {
      if (!filters[key] || this.passesFilter(value, filters[key])) {
        filteredReadings[key] = value;
      }
    });
    return { ...data, readings: filteredReadings };
  }

  private passesFilter(value: number, filter: any): boolean {
    if (typeof filter === "object") {
      if (filter.min !== undefined && value < filter.min) return false;
      if (filter.max !== undefined && value > filter.max) return false;
    }
    return true;
  }

  getTopology(): any {
    const nodes: any[] = [];
    const edges: any[] = [];
    
    this.nodes.forEach(node => {
      nodes.push({
        id: node.id,
        label: node.type,
        data: { status: node.status, location: node.location }
      });
      
      node.neighbors.forEach(neighborId => {
        if (this.nodes.has(neighborId)) {
          edges.push({
            source: node.id,
            target: neighborId,
            label: "connected"
          });
        }
      });
    });
    
    return { nodes, edges };
  }

  fuseSensorData(nodeIds: string[]): Record<string, number> {
    const fused: Record<string, number> = {};
    let count = 0;
    
    nodeIds.forEach(nodeId => {
      const nodeData = this.dataFlows.get(nodeId);
      if (nodeData && nodeData.length > 0) {
        const latest = nodeData[nodeData.length - 1];
        Object.entries(latest.readings).forEach(([key, value]) => {
          fused[key] = (fused[key] || 0) + value;
        });
        count++;
      }
    });
    
    if (count > 0) {
      Object.keys(fused).forEach(key => {
        fused[key] = fused[key] / count;
      });
    }
    
    return fused;
  }
}

const sensorMesh = new SensorMesh();

const handleRequest = async (request: Request): Promise<Response> => {
  const url = new URL(request.url);
  const path = url.pathname;
  const method = request.method;

  const headers = {
    "Content-Type": "application/json",
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": "default-src 'self'; script-src 'self'; style-src 'self'",
    "Access-Control-Allow-Origin": "*"
  };

  if (path === "/health") {
    return new Response(JSON.stringify({ status: "healthy", timestamp: Date.now() }), { headers });
  }

  if (path === "/api/sensors" && method === "GET") {
    const sensors = sensorMesh.discoverNodes();
    return new Response(JSON.stringify({ sensors }), { headers });
  }

  if (path === "/api/subscribe" && method === "POST") {
    try {
      const body = await request.json() as Partial<Subscription>;
      const subId = `sub-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
      const subscription: Subscription = {
        id: subId,
        topic: body.topic || "sensors/#",
        callback: body.callback || "",
        filters: body.filters || {}
      };
      
      return new Response(JSON.stringify({ 
        subscriptionId: subId, 
        message: "Subscription created" 
      }), { headers });
    } catch (error) {
      return new Response(JSON.stringify({ error: "Invalid request" }), { 
        status: 400, 
        headers 
      });
    }
  }

  if (path === "/api/topology" && method === "GET") {
    const topology = sensorMesh.getTopology();
    return new Response(JSON.stringify(topology), { headers });
  }

  if (path === "/api/fuse" && method === "POST") {
    try {
      const body = await request.json() as { nodes: string[] };
      const fused = sensorMesh.fuseSensorData(body.nodes || []);
      return new Response(JSON.stringify({ fusedData: fused }), { headers });
    } catch (error) {
      return new Response(JSON.stringify({ error: "Invalid request" }), { 
        status: 400, 
        headers 
      });
    }
  }

  if (path === "/api/data" && method === "POST") {
    try {
      const data = await request.json() as SensorData;
      sensorMesh.processSensorData(data);
      return new Response(JSON.stringify({ received: true }), { headers });
    } catch (error) {
      return new Response(JSON.stringify({ error: "Invalid data format" }), { 
        status: 400, 
        headers 
      });
    }
  }

  return new Response(JSON.stringify({ 
    error: "Not found",
    endpoints: [
      "GET /api/sensors",
      "POST /api/subscribe",
      "GET /api/topology",
      "POST /api/fuse",
      "POST /api/data",
      "GET /health"
    ]
  }), { 
    status: 404, 
    headers 
  });
};

const worker: ExportedHandler = {
  async fetch(request: Request): Promise<Response> {
    return handleRequest(request);
  }
};
const sh={"Content-Security-Policy":"default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; font-src 'self' https://fonts.gstatic.com; img-src 'self' data: https:; frame-ancestors 'none'","X-Frame-Options":"DENY"};
export default{async fetch(r:Request){const u=new URL(r.url);if(u.pathname==='/health')return new Response(JSON.stringify({status:"ok"}),{headers:{"Content-Type":"application/json",...sh}});return new Response(html,{headers:{"Content-Type":"text/html;charset=UTF-8",...sh}});}};