import { automaticChartColors } from "./core/chart-color";
import { finite, unique, type VisualizationItem } from "./visualization";
export interface SankeyNode extends VisualizationItem {}
export interface SankeyLink extends VisualizationItem { source:string; target:string; value:number }
export interface SankeyData { nodes:readonly SankeyNode[]; links:readonly SankeyLink[] }
/** Validate before handing fresh copies to LayerChart's mutating layout engine. */
export function sankeyData(data:SankeyData) {
  unique(data.nodes,"Sankey nodes");unique(data.links,"Sankey links");
  const byId=new Map(data.nodes.map(n=>[n.id,n]));const outgoing=new Map<string,string[]>();
  for(const link of data.links) {
    if(!byId.has(link.source)||!byId.has(link.target))throw new Error("Sankey references an unknown node");
    if(finite(link.value,link.id)<0)throw new Error("Sankey weights must be non-negative");
    outgoing.set(link.source,[...(outgoing.get(link.source)??[]),link.target]);
  }
  const active=new Set<string>(),done=new Set<string>();
  function visit(id:string) {if(active.has(id))throw new Error("Sankey requires an acyclic flow; represent retries as separate stages");if(done.has(id))return;active.add(id);for(const next of outgoing.get(id)??[])visit(next);active.delete(id);done.add(id);}
  for(const node of data.nodes)visit(node.id);
  const links=data.links.filter(l=>l.value>0).map(l=>({...l}));
  const used=new Set(links.flatMap(l=>[l.source,l.target]));
  return {nodes:automaticChartColors(data.nodes).filter(n=>used.has(n.id)),links};
}
/**
 * The data explorer's rows: every flow, then every stage the chart draws with
 * its throughput (the larger of what enters and what leaves it). A selectable
 * stage is a mark too, so it needs a row to stay reachable from a control that
 * meets the touch floor.
 */
export function sankeyRows(data:SankeyData, format:(value:number)=>string) {
  const label=(id:string)=>data.nodes.find(n=>n.id===id)?.label;
  const flows=data.links.map(l=>({...l,value:format(l.value),description:`${label(l.source)} to ${label(l.target)}`}));
  const drawn=data.links.filter(l=>l.value>0);
  const throughput=(id:string)=>Math.max(...(["source","target"] as const).map(end=>drawn.filter(l=>l[end]===id).reduce((sum,l)=>sum+l.value,0)));
  const stages=data.nodes.filter(n=>drawn.some(l=>l.source===n.id||l.target===n.id)).map(n=>({id:n.id,label:n.label,value:format(throughput(n.id))}));
  return [...flows,...stages];
}
