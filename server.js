// Raganork-MD deploy site.
// Flow: number daalo -> pairing code -> WhatsApp me link karo -> session (RGNK~xxx) ban jaata hai
// aur seedha aapke PostgreSQL database me Raganork ke format me save hota hai.
//
// Bot me sirf ye set karna hai:
//   SESSION=RGNK~xxxxx
//   DATABASE_URL=<wahi postgres url jo yahan diya>
// Bot boot pe apne database se hi creds uthaa lega (koi Raganork backend ki zarurat nahi).

const express = require('express')
const cors = require('cors')
const path = require('path')
const pino = require('pino')

const {
  default: makeWASocket,
  initAuthCreds,
  fetchLatestBaileysVersion,
  DisconnectReason,
  Browsers,
  delay,
} = require('@whiskeysockets/baileys')

const { Sequelize, DataTypes } = require('sequelize')

// Server proxy ke peeche ho to HTTPS_PROXY/HTTP_PROXY set karo (production me zarurat nahi).
const proxyUrl = process.env.HTTPS_PROXY || process.env.HTTP_PROXY
let proxyAgent = null
if (proxyUrl) {
  const { HttpsProxyAgent } = require('https-proxy-agent')
  proxyAgent = new HttpsProxyAgent(proxyUrl)
}

const app = express()
app.use(cors())
app.use(express.json())
app.use(express.static(path.join(__dirname, 'public')))

// ---------------------------------------------------------------------------
// Baileys serialization — Raganork ke bufferReplacer se bilkul same
// ---------------------------------------------------------------------------
function bufferReplacer(_, value) {
  if (
    Buffer.isBuffer(value) ||
    value instanceof Uint8Array ||
    (value && value.type === 'Buffer' && value.data !== undefined)
  ) {
    return { type: 'Buffer', data: Buffer.from(value?.data ?? value).toString('base64') }
  }
  return value
}
const serialize = (value) => JSON.stringify(value, bufferReplacer)

// ---------------------------------------------------------------------------
// Memory auth state — pairing ke dauraan creds + keys yahin capture hote hain
// ---------------------------------------------------------------------------
function createMemoryAuth() {
  const creds = initAuthCreds()
  const keys = {}
  return {
    creds,
    keys,
    state: {
      creds,
      keys: {
        get: (type, ids) => {
          const out = {}
          for (const id of ids) {
            const name = `${type}-${id}`
            if (keys[name] !== undefined) out[id] = keys[name]
          }
          return out
        },
        set: (data) => {
          for (const type in data) {
            for (const id in data[type]) {
              const name = `${type}-${id}`
              const value = data[type][id]
              if (value === undefined || value === null) delete keys[name]
              else keys[name] = value
            }
          }
        },
        transaction: async (handler) => {
          await handler()
        },
      },
    },
  }
}

// ---------------------------------------------------------------------------
// Database — Raganork ke exact tables: WhatsappSessions / WhatsappSessionKeys
// (Sequelize default table naming + columns, isliye schema exactly match karta hai)
// ---------------------------------------------------------------------------
const dbCache = new Map()

function getDb(databaseUrl) {
  if (dbCache.has(databaseUrl)) return dbCache.get(databaseUrl)

  const useSsl = !['false', '0', 'off', 'no'].includes(
    String(process.env.DATABASE_SSL ?? 'true').trim().toLowerCase(),
  )

  const sequelize = new Sequelize(databaseUrl, {
    dialectOptions: useSsl ? { ssl: { require: true, rejectUnauthorized: false } } : {},
    logging: false,
    pool: { max: 5, min: 0, acquire: 30000, idle: 10000 },
  })

  const WhatsappSession = sequelize.define('WhatsappSession', {
    sessionId: { type: DataTypes.STRING, primaryKey: true, allowNull: false },
    sessionData: { type: DataTypes.TEXT, allowNull: true },
    creds: { type: DataTypes.TEXT, allowNull: true },
    storageVersion: { type: DataTypes.INTEGER, allowNull: true },
  })

  const WhatsappSessionKey = sequelize.define(
    'WhatsappSessionKey',
    {
      sessionId: { type: DataTypes.STRING, primaryKey: true, allowNull: false },
      keyName: { type: DataTypes.STRING, primaryKey: true, allowNull: false },
      value: { type: DataTypes.TEXT, allowNull: false },
    },
    { timestamps: false, indexes: [{ fields: ['sessionId'] }] },
  )

  const db = { sequelize, WhatsappSession, WhatsappSessionKey }
  dbCache.set(databaseUrl, db)
  return db
}

async function saveSession(databaseUrl, sessionId, creds, keys) {
  const { sequelize, WhatsappSession, WhatsappSessionKey } = getDb(databaseUrl)
  await sequelize.authenticate()
  await WhatsappSession.sync()
  await WhatsappSessionKey.sync()

  const rows = Object.entries(keys)
    .filter(([, value]) => value !== undefined && value !== null)
    .map(([keyName, value]) => ({ sessionId, keyName, value: serialize(value) }))

  await sequelize.transaction(async (transaction) => {
    await WhatsappSession.upsert(
      { sessionId, creds: serialize(creds), storageVersion: 3 },
      { fields: ['creds', 'storageVersion'], transaction },
    )
    await WhatsappSessionKey.destroy({ where: { sessionId }, transaction })
    for (let i = 0; i < rows.length; i += 300) {
      await WhatsappSessionKey.bulkCreate(rows.slice(i, i + 300), { transaction })
    }
  })

  return rows.length
}

// ---------------------------------------------------------------------------
// Pairing
// ---------------------------------------------------------------------------
const jobs = new Map()

let cachedVersion
async function getVersion() {
  if (cachedVersion !== undefined) return cachedVersion
  try {
    const res = await fetchLatestBaileysVersion()
    cachedVersion = res.version
  } catch (e) {
    cachedVersion = undefined
  }
  return cachedVersion
}

function formatCode(code) {
  const text = String(code || '')
  return text.length === 8 ? `${text.slice(0, 4)}-${text.slice(4)}` : text
}

function newId() {
  return 'rgnk' + Math.random().toString(36).slice(2, 8)
}

async function createSocket(job) {
  const version = await getVersion()

  const sock = makeWASocket({
    version,
    auth: job.auth.state,
    printQRInTerminal: false,
    logger: pino({ level: 'silent' }),
    browser: Browsers.ubuntu('Chrome'),
    agent: proxyAgent || undefined,
  })
  job.sock = sock

  sock.ev.on('creds.update', (update) => Object.assign(job.auth.creds, update))

  sock.ev.on('connection.update', async ({ connection, lastDisconnect }) => {
    if (connection === 'open') {
      if (job.status === 'done' || job.saving) return
      job.saving = true
      job.status = 'connected'
      await delay(1500) // keys flush hone do
      try {
        await saveSession(job.databaseUrl, job.id, job.auth.creds, job.auth.keys)
        job.session = `RGNK~${job.id}`
        job.status = 'done'
      } catch (e) {
        job.status = 'error'
        job.error = 'Pairing ho gayi lekin database me save nahi hua: ' + e.message
      }
      try {
        sock.end()
      } catch (_) {}
      return
    }

    if (connection === 'close') {
      if (job.status === 'done') return
      const statusCode = lastDisconnect?.error?.output?.statusCode
      if (statusCode === DisconnectReason.loggedOut) {
        job.status = 'error'
        job.error = 'Session logged out. Dobara try karein.'
      } else if (statusCode === DisconnectReason.restartRequired) {
        // pairing ke baad WhatsApp restart maangta hai — same creds se dobara connect
        try {
          await createSocket(job)
        } catch (e) {
          job.status = 'error'
          job.error = e.message
        }
      } else if (!job.pairingCode) {
        job.status = 'error'
        job.error = 'Connection band ho gayi. Dobara try karein.'
      }
    }
  })

  if (!job.auth.creds.registered && !job.pairingCode) {
    await delay(3000) // socket connect hone ka intezaar
    const code = await sock.requestPairingCode(job.number)
    job.pairingCode = formatCode(code)
    job.status = 'awaiting_link'
  }

  return sock
}

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------
app.post('/api/pair', async (req, res) => {
  const number = String(req.body.number || '').replace(/[^0-9]/g, '')
  const databaseUrl = String(req.body.databaseUrl || '').trim()

  if (number.length < 8 || number.length > 15) {
    return res.status(400).json({ error: 'Sahi WhatsApp number daalein (country code ke saath, bina + ya space).' })
  }
  if (!/^postgres(ql)?:\/\//i.test(databaseUrl)) {
    return res.status(400).json({ error: 'Sahi PostgreSQL DATABASE_URL daalein (postgres:// se shuru hona chahiye).' })
  }

  const existing = [...jobs.values()].find((j) => j.number === number && j.status !== 'error')
  if (existing) {
    return res.json({
      id: existing.id,
      status: existing.status,
      pairingCode: existing.pairingCode,
      session: existing.session,
    })
  }

  const job = {
    id: newId(),
    number,
    databaseUrl,
    auth: createMemoryAuth(),
    pairingCode: null,
    session: null,
    status: 'starting',
    error: null,
    sock: null,
    saving: false,
  }
  jobs.set(job.id, job)

  try {
    await createSocket(job)
    res.json({ id: job.id, status: job.status, pairingCode: job.pairingCode })
  } catch (e) {
    job.status = 'error'
    job.error = e.message
    res.status(500).json({ error: e.message })
  }
})

app.get('/api/status/:id', (req, res) => {
  const job = jobs.get(req.params.id)
  if (!job) return res.status(404).json({ error: 'Job nahi mila.' })
  res.json({
    status: job.status,
    pairingCode: job.pairingCode,
    session: job.session,
    error: job.error,
  })
})

const PORT = process.env.PORT || 3000
app.listen(PORT, () => console.log(`Raganork deploy site chal rahi hai: http://localhost:${PORT}`))
