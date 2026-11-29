import { useEffect, useMemo } from 'react';
import {
  Background,
  Controls,
  MiniMap,
  ReactFlow,
  useNodesState,
  type Edge,
  type Node,
} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import { Server } from 'lucide-react';

type Props = {
  services?: string[];
};

export default function ServiceTopology({ services }: Props) {
  const serviceNodes: Node[] = useMemo(() => {
    if (!services?.length) return [];
    return services.slice(0, 12).map((s, i) => ({
      id: String(s),
      position: { x: 140 + (i % 3) * 210, y: 90 + Math.floor(i / 3) * 135 },
      data: { label: String(s) },
      type: 'default',
      style: {
        background: i === 0 ? '#fff7f7' : '#ffffff',
        color: '#263548',
        border: i === 0 ? '1px solid #d98383' : '1px solid #dbe3ec',
        borderRadius: 10,
        padding: '14px 18px',
        fontSize: 12,
        fontWeight: 600,
        boxShadow: i === 0 ? '0 2px 8px #c25a5a12' : '0 1px 4px #23364a08',
      },
    }));
  }, [services]);

  const [nodes, setNodes, onNodesChange] = useNodesState(serviceNodes);
  useEffect(() => {
    setNodes(serviceNodes);
  }, [serviceNodes, setNodes]);

  // No assumed causal edges: topology reflects affected-service metadata unless trace edges are explicitly inspected.
  const edges: Edge[] = [];

  if (!nodes.length) {
    return (
      <div className="emptyTopology">
        <Server size={18} />
        <span>Connect to a diagnosis to map its affected services.</span>
      </div>
    );
  }

  return (
    <div className="flowCanvas">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        onNodesChange={onNodesChange}
        fitView
        nodesDraggable
        nodesConnectable={false}
        proOptions={{ hideAttribution: true }}
      >
        <Background color="#26303c" gap={24} size={1} />
        <Controls showInteractive={false} />
        <MiniMap
          pannable
          zoomable
          nodeColor={(n) => (n.id === nodes[0]?.id ? '#a44b51' : '#313e51')}
        />
      </ReactFlow>
    </div>
  );
}
