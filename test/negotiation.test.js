/* eslint-env mocha */
const assert = require('node:assert/strict')
const { Server, SignalStructure, SignalType } = require('nethernet')

class Peer {
  candidates = []
  setRemoteDescription () {}
  createAnswer () { return { sdp: 'answer' } }
  setLocalDescription (answer) { this.localDescription = answer }
  addIceCandidate ({ candidate }) { this.candidates.push(candidate) }
  close () {}
}

const offer = networkId => new SignalStructure(SignalType.ConnectRequest, 7n, 'offer', networkId)

describe('server negotiation', () => {
  let server
  function setup (options, PeerClass = Peer) {
    server = new Server(options)
    server.webrtc = { RTCPeerConnection: PeerClass }
  }
  afterEach(() => server.close())

  it('routes candidates and errors by network and connection ID', async () => {
    setup()
    await server.handleOffer(offer(1n), () => {})
    await server.handleOffer(offer(2n), () => {})
    const first = server.getConnection(offer(1n))
    const second = server.getConnection(offer(2n))
    assert.notEqual(first.address, second.address)
    await server.handleCandidate(new SignalStructure(SignalType.CandidateAdd, 7n, 'ice', 2n))
    assert.deepEqual(first.rtcConnection.candidates, [])
    assert.deepEqual(second.rtcConnection.candidates, ['ice'])
    server.handleConnectError(new SignalStructure(SignalType.ConnectError, 7n, '8', 2n))
    assert.equal(second.closed, true)
    assert.equal(first.closed, false)
  })
})
