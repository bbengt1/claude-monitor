const express = require('express');
const { spawn } = require('child_process');
const path = require('path');

const app = express();
const PORT = 3000;

// Store connected SSE clients
let clients = [];

// Current Claude Code process state
let currentProcess = null;
let processState = {
  status: 'idle', // idle, running, completed, error
  prompt: '',
  messages: [],
  todos: [],
  startTime: null,
  endTime: null
};

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// SSE endpoint for real-time updates
app.get('/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('Access-Control-Allow-Origin', '*');

  // Send current state immediately
  res.write(`data: ${JSON.stringify({ type: 'state', data: processState })}\n\n`);

  clients.push(res);

  req.on('close', () => {
    clients = clients.filter(client => client !== res);
  });
});

// Broadcast to all connected clients
function broadcast(event) {
  clients.forEach(client => {
    client.write(`data: ${JSON.stringify(event)}\n\n`);
  });
}

// Start a new Claude Code task
app.post('/start', (req, res) => {
  const { prompt, workingDir } = req.body;

  if (!prompt) {
    return res.status(400).json({ error: 'Prompt is required' });
  }

  if (currentProcess) {
    return res.status(400).json({ error: 'A process is already running' });
  }

  // Reset state
  processState = {
    status: 'running',
    prompt: prompt,
    messages: [],
    todos: [],
    startTime: new Date().toISOString(),
    endTime: null
  };

  broadcast({ type: 'state', data: processState });

  // Spawn Claude Code with streaming JSON output
  const args = [
    '--print',
    '--output-format', 'stream-json',
    prompt
  ];

  const options = {
    cwd: workingDir || process.cwd(),
    env: { ...process.env }
  };

  currentProcess = spawn('claude', args, options);

  let buffer = '';

  currentProcess.stdout.on('data', (data) => {
    buffer += data.toString();

    // Process complete JSON lines
    const lines = buffer.split('\n');
    buffer = lines.pop(); // Keep incomplete line in buffer

    for (const line of lines) {
      if (line.trim()) {
        try {
          const event = JSON.parse(line);
          processEvent(event);
        } catch (e) {
          // Not valid JSON, treat as plain text
          addMessage('system', line);
        }
      }
    }
  });

  currentProcess.stderr.on('data', (data) => {
    addMessage('error', data.toString());
  });

  currentProcess.on('close', (code) => {
    processState.status = code === 0 ? 'completed' : 'error';
    processState.endTime = new Date().toISOString();
    broadcast({ type: 'state', data: processState });
    currentProcess = null;
  });

  currentProcess.on('error', (err) => {
    processState.status = 'error';
    addMessage('error', `Failed to start Claude Code: ${err.message}`);
    processState.endTime = new Date().toISOString();
    broadcast({ type: 'state', data: processState });
    currentProcess = null;
  });

  res.json({ success: true, message: 'Claude Code started' });
});

// Stop the current process
app.post('/stop', (req, res) => {
  if (currentProcess) {
    currentProcess.kill('SIGTERM');
    processState.status = 'stopped';
    processState.endTime = new Date().toISOString();
    broadcast({ type: 'state', data: processState });
    currentProcess = null;
    res.json({ success: true, message: 'Process stopped' });
  } else {
    res.status(400).json({ error: 'No process running' });
  }
});

// Get current state
app.get('/state', (req, res) => {
  res.json(processState);
});

// Process Claude Code streaming events
function processEvent(event) {
  switch (event.type) {
    case 'assistant':
      if (event.message?.content) {
        for (const block of event.message.content) {
          if (block.type === 'text') {
            addMessage('assistant', block.text);
          } else if (block.type === 'tool_use') {
            addMessage('tool', `Using tool: ${block.name}`, block);
          }
        }
      }
      break;

    case 'user':
      if (event.message?.content) {
        for (const block of event.message.content) {
          if (block.type === 'tool_result') {
            addMessage('tool_result', `Tool result`, block);
          }
        }
      }
      break;

    case 'result':
      if (event.result) {
        addMessage('result', event.result);
      }
      break;

    default:
      // Handle other event types
      if (event.type) {
        addMessage('event', JSON.stringify(event));
      }
  }

  // Extract todos if present
  if (event.todos) {
    processState.todos = event.todos;
    broadcast({ type: 'todos', data: event.todos });
  }
}

function addMessage(type, content, metadata = null) {
  const message = {
    id: Date.now() + Math.random(),
    type,
    content,
    metadata,
    timestamp: new Date().toISOString()
  };
  processState.messages.push(message);
  broadcast({ type: 'message', data: message });
}

app.listen(PORT, () => {
  console.log(`Claude Code Monitor running at http://localhost:${PORT}`);
});
