# Network Types

Purpose-built types for storing network-related data with validation and efficient binary storage.

## IpAddr

A **mixed fleet** sends both address families. Convert a legacy terminal and a new terminal with the same type. The second address contracts to <mark>2001:db8::7</mark>. The address payload uses four bytes for IPv4 or sixteen for IPv6.

```sql run Import two generations of terminals
SELECT CAST('192.0.2.7' AS IPADDR) AS older,
       CAST('2001:db8:0:0:0:0:0:7' AS IPADDR)
       AS newer
```

## Ipv4

The legacy display controller accepts only four-byte addresses. Its inventory entry reads <mark>192.0.2.15</mark>. Replace it with `2001:db8::7` to catch a device that needs the dual-stack inventory.

```sql run Check a legacy controller
SELECT CAST('192.0.2.15' AS IPV4) AS display_ip
```

## Ipv6

Normalize expanded addresses before comparing **gateway inventories**. Eight hex groups become <mark>2001:db8::1</mark>. Both spellings identify the same sixteen address bytes.

```sql run Shorten a gateway address
SELECT CAST(
  '2001:0db8:0000:0000:0000:0000:0000:0001'
  AS IPV6) AS gateway
```

## MacAddr

A kiosk can obtain a new IP lease while its network interface stays the same. Record the six interface bytes separately. The mixed-case inventory value prints as <mark>02:ab:cd:00:01:02</mark>.

```sql run Identify a kiosk interface
SELECT CAST('02:AB:CD:00:01:02' AS MACADDR)
       AS interface_id
```

## Cidr

Reserve a **network prefix** for terminal displays. In <mark>192.0.2.0/24</mark>, one byte records the 24 prefix bits alongside the four IPv4 bytes. Try `/33` to see the IPv4 limit.

```sql run Validate a display network
SELECT CAST('192.0.2.0/24' AS CIDR)
       AS display_network
```

## Subnet

An older inventory sends the address and a four-byte mask. The eight-byte subnet displays as <mark>192.0.2.0/24</mark>. Replace the final `255.0` with `0.0` and check how many prefix bits remain.

```sql run Read a dotted mask
SELECT CAST('192.0.2.0/255.255.255.0' AS SUBNET)
       AS imported_network
```

## Port

TCP and UDP listeners can share a **port number**. Keep the protocol alongside the two-byte port. The two spellings below both produce <mark>53</mark>. Values outside 0 through 65535 fail conversion.

```sql run Compare two DNS listeners
SELECT CAST('00053' AS PORT) AS tcp_port,
       CAST(53 AS PORT) AS udp_port
```

## Example: Network Inventory

```sql
CREATE TABLE network_inventory (
  hostname Text NOT NULL,
  ip IpAddr NOT NULL,
  mac MacAddr,
  subnet Cidr,
  ssh_port Port DEFAULT 22,
  mgmt_ip Ipv4
)
```

```bash
curl -X POST http://127.0.0.1:5000/collections/network_inventory/rows \
  -H 'content-type: application/json' \
  -d '{
    "fields": {
      "hostname": "web-01",
      "ip": "10.0.1.10",
      "mac": "AA:BB:CC:DD:EE:FF",
      "subnet": "10.0.1.0/24",
      "ssh_port": 22
    }
  }'
```
