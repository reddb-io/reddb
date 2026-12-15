// Each guide pairs a decision with an observable result in the adjacent SQL example.
export const typeGuides = {
  overview: {
    task: 'Keep the zeros on a gate label',
    why: 'A gate label appears on a boarding pass exactly as the airport printed it. A seat count feeds a sum. Use <strong>TEXT</strong> for the label and <strong>INTEGER</strong> for the count. Once a writer drops leading zeros, a reader needs a separate formatting rule to recover them.',
    try: 'Both columns start with <code>0012</code>. Look for <mark>0012</mark> under gate and <mark>12</mark> under seats. Change the input to <code>0007</code> and compare again.',
  },
  primitives: {
    task: 'Flag short flights as fares change',
    why: 'Store the route codes as text and the duration as whole minutes. A fare in integer cents can be added exactly when all prices share a currency. Compute <strong>short_flight</strong> from the duration so a change in the cutoff needs no update to stored rows.',
    try: 'Compare the minutes with the boolean result. Set the cutoff to the exact duration of the flight. The strict <code>&lt;</code> comparison now returns <mark>false</mark>.',
  },
  temporal: {
    task: 'Order two boarding scans in the same second',
    why: 'If a scanner reports only whole seconds, two events can tie. <strong>TIMESTAMPMS</strong> keeps the milliseconds in the same eight-byte integer payload as TIMESTAMP. Choose the unit at ingestion. Multiplying whole seconds by 1,000 later cannot recover the original order.',
    try: 'The two values end in <mark>125</mark> and <mark>890</mark>. They are 765 milliseconds apart. Drop the last three digits from each and both scans land in second 1705312200.',
  },
  temperature: {
    task: 'Compare readings from two terminals',
    why: 'A sensor reports Celsius and a dashboard displays Fahrenheit. Keeping the <strong>unit with the reading</strong> lets both clients use the same conversion and avoids a second stored column that could drift out of sync.',
    try: 'The result for 20 °C is <mark>68</mark> °F. Change the input to <code>0 C</code> and check that the result becomes 32.',
  },
  network: {
    task: 'Normalize a service endpoint',
    why: 'Separate the address from the port so a reader can use either part without splitting a string. <strong>PORT</strong> uses an unsigned 16-bit payload and checks the range on conversion. That gives every importer the same upper bound.',
    try: 'The port <code>00443</code> becomes <mark>443</mark>. Change it to <code>65536</code> to see a range error. Use IPADDR when a column needs to accept both IPv4 and IPv6.',
  },
  geo: {
    task: 'Put an airport on the map',
    why: 'Keep latitude and longitude together in one <strong>GEOPOINT</strong>. The pair uses eight bytes of coordinate data, half the payload of two 64-bit floats. The tradeoff is a grid of one millionth of a degree. Record size also includes storage overhead.',
    try: 'Load the airport map and select Lisbon. Inspect the two values in the drawer, then select Madrid. The first coordinate is <mark>latitude</mark> and the second is longitude. Both airports lie west of Greenwich.',
  },
  locale: {
    task: 'Group airports by country without guessing the currency',
    why: 'Store a common country code instead of repeating translated country names. Keep the currency separate so a quote can use a different unit. <strong>COUNTRY2</strong> checks the shape of the code. The application still needs an authoritative list of assigned codes.',
    try: 'Compare GIG and GRU. Both return <mark>BR</mark>, BRA and BRL. LHR returns GB, GBR and GBP. <a href="../#airport-country-codes">Try a lowercase insert</a> to see normalization on write.',
  },
  references: {
    task: 'Connect a flight record to two graph nodes',
    why: 'Store the origin and destination as <strong>NODEREF</strong> values. A hundred flights can point to one airport without copying its name and coordinates into every record. Reading those details costs a lookup. Keep a snapshot when the name at booking time matters.',
    try: 'The two IDs, <mark>42</mark> and <mark>43</mark>, identify the endpoints. Swap them to reverse direction. Casting an ID creates a typed value. It does not create a graph edge or check that a node exists.',
  },
  secrets: {
    task: 'Decide what a reader can recover',
    why: 'A service may need to recover an API token to call a provider. A login only needs to check a candidate. Use <strong>SECRET</strong> for the token and <strong>PASSWORD</strong> for verification. This keeps reversible credentials out of the login table.',
    try: 'The browser query masks every meeting point except LIS with <mark>***</mark>. This changes only the displayed result. For actual credential storage, run the server examples below and compare a matching and a different candidate with VERIFY_PASSWORD.',
  },
  validation: {
    task: 'Catch a mismatched country code at import',
    why: 'Two feeds send lowercase and uppercase country codes. Normalize them at the type boundary so every report can group on the same value. A <strong>COUNTRY2</strong> column also catches a feed that accidentally sends the three-letter field.',
    try: 'The lowercase inputs become <mark>BR</mark> and BRL. Replace <code>br</code> with <code>bra</code> to see the conversion fail. Switch the target to COUNTRY3 to accept the longer code.',
  },
}
