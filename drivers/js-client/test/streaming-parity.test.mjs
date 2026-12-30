import * as nodeStreaming from '../src/streaming.js'
import * as webStreaming from '../src/streaming-web.js'
import { runStreamingParitySuite } from './streaming-parity-suite.mjs'

runStreamingParitySuite('node', nodeStreaming)
runStreamingParitySuite('web', webStreaming)
