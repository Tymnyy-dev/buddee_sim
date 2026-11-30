import { createServer } from 'node:http'
import { handle } from './simulator/http.js'

const port = Number(process.env.SIM_PORT ?? 8090)
createServer((request, response) => {
  handle(request, response).catch(() => {
    if (!response.headersSent) response.writeHead(500)
    response.end()
  })
}).listen(port, process.env.SIM_HOST ?? '127.0.0.1', () => {
  console.log(`Buddee Simulator: http://127.0.0.1:${port}`)
})
