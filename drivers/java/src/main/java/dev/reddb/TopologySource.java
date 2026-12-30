package dev.reddb;
import com.fasterxml.jackson.databind.node.ObjectNode;
public interface TopologySource {
    ObjectNode topology(String protocol);
}
