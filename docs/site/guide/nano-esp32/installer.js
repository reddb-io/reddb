const version = document.querySelector('#nano-version')
const consent = document.querySelector('#nano-erase')
const install = document.querySelector('#nano-install')
const progress = document.querySelector('#nano progress')
const status = document.querySelector('#nano-status')
const release = document.querySelector('#nano-release')
const releases = release.href
const supported = window.isSecureContext && typeof navigator.serial?.requestPort === 'function'

function message(text, error = false) {
  status.textContent = text
  status.toggleAttribute('data-error', error)
}

async function download(image) {
  const response = await fetch('./' + image.version + '.bin', { redirect: 'error' })
  if (!response.ok) throw Error('Firmware download failed. Reload this page and retry.')
  const data = new Uint8Array(await response.arrayBuffer())
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', data))
  const hash = Array.from(digest, byte => byte.toString(16).padStart(2, '0')).join('')
  if (data.length !== 16 * 1024 * 1024 || hash !== image.sha256) {
    throw Error('The firmware failed its size or SHA-256 check. Nothing was written.')
  }
  return data
}

async function flash(image) {
  let transport
  let writing = false
  version.disabled = consent.disabled = install.disabled = true
  progress.hidden = true
  try {
    message('Select the Nano ESP32 in download mode.')
    // Web Serial requires transient user activation. Ask before the first network await.
    const port = await navigator.serial.requestPort({ filters: [{ usbVendorId: 0x303a }] })
    message('Downloading and checking RedDB Nano…')
    const [data, { ESPLoader, Transport }] = await Promise.all([download(image), import('./esptool.js')])
    message('Checking the chip and flash capacity…')
    transport = new Transport(port)
    const loader = new ESPLoader({ transport, baudrate: 115200 })
    await loader.main('no_reset')
    if (loader.chip.CHIP_NAME !== 'ESP32-S3' || loader.secureDownloadMode || !loader.IS_STUB ||
        await loader.detectFlashSize() !== '16MB') {
      throw Error('Expected an ESP32-S3 with 16 MiB flash in normal download mode. Nothing was written.')
    }
    const security = await loader.getSecurityInfo()
    if (security.parsedFlags.SECURE_BOOT_EN || security.flashCryptCnt !== 0) {
      throw Error('This test image requires a board without secure boot or flash encryption. Nothing was written.')
    }

    // After a chip erase the blank tail already reads as 0xff. Exclude it
    // from compression and transfer, but verify the entire image below.
    const last = data.findLastIndex(byte => byte !== 0xff)
    if (last < 0) throw Error('Empty firmware. Nothing was written.')
    const program = data.subarray(0, Math.ceil((last + 1) / 4096) * 4096)
    writing = true
    message('Erasing the flash. Keep USB connected…')
    await loader.eraseFlash()
    progress.value = 0
    progress.hidden = false
    message('Writing firmware. Keep USB connected…')
    await loader.writeFlash({
      fileArray: [{ data: program, address: 0 }],
      flashSize: 'keep', flashMode: 'keep', flashFreq: 'keep',
      eraseAll: false, compress: true,
      reportProgress(_, written, total) {
        const percent = Math.floor(written * 100 / total)
        if (progress.value !== percent) {
          progress.value = percent
          message('Writing firmware · ' + percent + '%')
        }
      },
    })
    message('Verifying the contents of the flash…')
    if (await loader.flashMd5sum(0, data.length) !== image.md5) {
      throw Error('Flash verification failed.')
    }
    try {
      await loader.after('hard_reset')
      message('RedDB Nano installed and verified. The recovery test runs on the board.')
    } catch {
      message('Flash verified. Press RST to start the recovery test.')
    }
  } catch (error) {
    progress.hidden = true
    if (!transport && error.name === 'NotFoundError') {
      message('No port selected. Nothing was written.')
    } else {
      message(error.message + (writing ? ' Flash may be incomplete. Reenter download mode and retry.'
        : ' Check the cable and download mode, then retry.'), true)
    }
  } finally {
    if (transport) await transport.disconnect().catch(() => {}) // USB may disappear on reset.
    consent.checked = false
    version.disabled = consent.disabled = false
  }
}

async function start() {
  const response = await fetch('./firmware.json', { cache: 'no-store' })
  if (!response.ok) throw Error()
  const images = (await response.json()).filter(image =>
    /^\d+\.\d+\.\d+$/.test(image.version) && /^[a-f0-9]{64}$/.test(image.sha256) &&
    /^[a-f0-9]{32}$/.test(image.md5))
  if (!images.length) {
    version.replaceChildren(new Option('No firmware available'))
    message('No verified Nano firmware is available yet. Check back after a stable firmware release.')
    return
  }
  const labels = ['Latest available', 'Previous', 'Two releases earlier']
  version.replaceChildren(...images.map(({ version }, i) => new Option(labels[i], version)))
  version.disabled = false
  function select() {
    install.disabled = true
    consent.checked = false
    progress.hidden = true
    release.href = releases + '/tag/v' + version.value
    release.textContent = 'View release on GitHub ↗'
    message(supported ? 'Ready to request USB access.' : 'Use Chrome or Edge on desktop over HTTPS for Web Serial.')
  }
  select()
  version.addEventListener('change', select)
  if (!supported) return
  consent.disabled = false
  consent.addEventListener('change', () => { install.disabled = !consent.checked })
  install.addEventListener('click', () => {
    if (consent.checked && !install.disabled) flash(images[version.selectedIndex])
  })
}

start().catch(() => {
  version.replaceChildren(new Option('Releases unavailable'))
  message('Could not load the firmware list. Reload this page or check GitHub.', true)
})
