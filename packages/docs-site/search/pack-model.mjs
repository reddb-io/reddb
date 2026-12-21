// Regenerate only when deliberately updating the vendored docs model.
// Usage: node packages/docs-site/search/pack-model.mjs [download-directory]
import { createHash } from 'node:crypto'
import { readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { gzipSync } from 'node:zlib'

const revision = '4b7425b7053e9976684c939bb1715f718d75b175'
async function pinned(file, digest) {
  const local = process.argv[2]
  const data = local ? await readFile(join(local, file))
    : Buffer.from(await (await fetch(`https://huggingface.co/SGStellar/potion-mxbai-micro/resolve/${revision}/${file}`)).arrayBuffer())
  if (createHash('sha256').update(data).digest('hex') !== digest) throw Error('Unexpected ' + file)
  return data
}
const weights = await pinned('model.safetensors', 'bc02e4572a80e7dcf42ee44a90e13449c1084eaa301b04c4c622b52dbe7f112c')
const tokenizer = await pinned('tokenizer.json', '5f4ee6ea37ac12b99381bd53eaf33f4ebd84662d2ad76f7327f32d00af44c2b9')
const start = 8 + Number(weights.readBigUInt64LE())
const header = JSON.parse(weights.subarray(8, start))
function tensor(name) {
  const [from, to] = header[name].data_offsets
  return weights.subarray(start + from, start + to)
}
const vocab = []
for (const [word, id] of Object.entries(JSON.parse(tokenizer).model.vocab)) vocab[id] = word
const original = tensor('mapping')
const mapping = Buffer.alloc(vocab.length * 2)
for (let i = 0; i < vocab.length; i++) mapping.writeUInt16LE(original.readUInt32LE(4 * i), 2 * i)
const notice = await readFile(new URL('./LICENSE.txt', import.meta.url), 'utf8')
const bytes = Buffer.concat([Buffer.from(notice.replaceAll('\r\n', '\n') + '\0'),
  tensor('embeddings'), tensor('weights'), mapping, Buffer.from(vocab.join('\n'))])
await writeFile(new URL('./potion.bin.gz', import.meta.url), gzipSync(bytes, { level: 9 }))
console.log('Uncompressed model SHA-256:', createHash('sha256').update(bytes).digest('hex'))
