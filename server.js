const express = require('express');
const fs = require('fs');
const path = require('path');
const os = require('os');

const app = express();
const PORT = 3000;

// Claude sessions directory
const CLAUDE_DIR = path.join(os.homedir(), '.claude');
const PROJECTS_DIR = path.join(CLAUDE_DIR, 'projects');

// Store connected SSE clients
let clients = [];

// Current watching state
let currentWatcher = null;
let watchedFile = null;
let filePosition = 0;

let processState = {
  status: 'idle', // idle, watching, error
  sessionId: '',
  sessionPath: '',
  projectPath: '',
  messages: [],
  todos: [],
  startTime: null,
  lastUpdate: null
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

// List available projects
app.get('/projects', (req, res) => {
  try {
    if (!fs.existsSync(PROJECTS_DIR)) {
      return res.json({ projects: [] });
    }

    const projects = fs.readdirSync(PROJECTS_DIR)
      .filter(name => {
        const fullPath = path.join(PROJECTS_DIR, name);
        return fs.statSync(fullPath).isDirectory();
      })
      .map(name => {
        // Convert encoded path back to readable format
        const readablePath = name.replace(/-/g, '/').replace(/^\//, '');
        return {
          id: name,
          path: readablePath,
          fullPath: path.join(PROJECTS_DIR, name)
        };
      });

    res.json({ projects });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// List sessions for a project
app.get('/sessions/:projectId', (req, res) => {
  try {
    const projectDir = path.join(PROJECTS_DIR, req.params.projectId);

    if (!fs.existsSync(projectDir)) {
      return res.json({ sessions: [] });
    }

    const files = fs.readdirSync(projectDir)
      .filter(name => name.endsWith('.jsonl'))
      .map(name => {
        const fullPath = path.join(projectDir, name);
        const stats = fs.statSync(fullPath);
        const sessionId = name.replace('.jsonl', '');
        const isAgent = name.startsWith('agent-');

        return {
          id: sessionId,
          filename: name,
          fullPath: fullPath,
          isAgent: isAgent,
          size: stats.size,
          modified: stats.mtime,
          created: stats.birthtime
        };
      })
      .sort((a, b) => new Date(b.modified) - new Date(a.modified));

    res.json({ sessions: files });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Watch a specific session
app.post('/watch', (req, res) => {
  const { sessionPath, fromBeginning } = req.body;

  if (!sessionPath) {
    return res.status(400).json({ error: 'Session path is required' });
  }

  if (!fs.existsSync(sessionPath)) {
    return res.status(404).json({ error: 'Session file not found' });
  }

  // Stop any existing watcher
  stopWatching();

  // Reset state
  processState = {
    status: 'watching',
    sessionId: path.basename(sessionPath, '.jsonl'),
    sessionPath: sessionPath,
    projectPath: path.dirname(sessionPath),
    messages: [],
    todos: [],
    startTime: new Date().toISOString(),
    lastUpdate: null
  };

  watchedFile = sessionPath;

  // Read from beginning or just tail new content
  if (fromBeginning) {
    filePosition = 0;
  } else {
    const stats = fs.statSync(sessionPath);
    filePosition = stats.size;
  }

  // Initial read
  readNewContent();

  // Set up file watcher
  currentWatcher = fs.watch(sessionPath, (eventType) => {
    if (eventType === 'change') {
      readNewContent();
    }
  });

  // Also poll periodically in case fs.watch misses events
  const pollInterval = setInterval(() => {
    if (!watchedFile) {
      clearInterval(pollInterval);
      return;
    }
    readNewContent();
  }, 1000);

  broadcast({ type: 'state', data: processState });
  res.json({ success: true, message: 'Now watching session' });
});

// Stop watching
app.post('/stop', (req, res) => {
  stopWatching();
  processState.status = 'idle';
  broadcast({ type: 'state', data: processState });
  res.json({ success: true, message: 'Stopped watching' });
});

function stopWatching() {
  if (currentWatcher) {
    currentWatcher.close();
    currentWatcher = null;
  }
  watchedFile = null;
  filePosition = 0;
}

// Read new content from the watched file
function readNewContent() {
  if (!watchedFile || !fs.existsSync(watchedFile)) return;

  try {
    const stats = fs.statSync(watchedFile);
    if (stats.size <= filePosition) return;

    const stream = fs.createReadStream(watchedFile, {
      start: filePosition,
      encoding: 'utf8'
    });

    let buffer = '';

    stream.on('data', (chunk) => {
      buffer += chunk;
    });

    stream.on('end', () => {
      filePosition = stats.size;

      // Process complete lines
      const lines = buffer.split('\n');
      for (const line of lines) {
        if (line.trim()) {
          try {
            const event = JSON.parse(line);
            processSessionEvent(event);
          } catch (e) {
            // Skip invalid JSON
          }
        }
      }

      processState.lastUpdate = new Date().toISOString();
    });
  } catch (err) {
    console.error('Error reading file:', err);
  }
}

// Process Claude Code session JSONL events
function processSessionEvent(event) {
  // Skip meta messages and file snapshots
  if (event.isMeta || event.type === 'file-history-snapshot') {
    return;
  }

  // Extract todos if present
  if (event.todos) {
    processState.todos = event.todos;
    broadcast({ type: 'todos', data: event.todos });
  }

  const timestamp = event.timestamp || new Date().toISOString();

  if (event.type === 'user' && event.message) {
    const content = event.message.content;

    if (typeof content === 'string') {
      // User text message
      if (!content.includes('<local-command') && !content.includes('<command-')) {
        addMessage('user', content, null, timestamp);
      }
    } else if (Array.isArray(content)) {
      // Tool results
      for (const block of content) {
        if (block.type === 'tool_result') {
          const resultContent = typeof block.content === 'string'
            ? block.content
            : JSON.stringify(block.content, null, 2);
          addMessage('tool_result', `Tool result (${block.tool_use_id?.slice(-8) || 'unknown'})`, {
            tool_use_id: block.tool_use_id,
            content: block.content,
            is_error: block.is_error
          }, timestamp);
        }
      }
    }
  } else if (event.type === 'assistant' && event.message) {
    const content = event.message.content;

    if (Array.isArray(content)) {
      for (const block of content) {
        if (block.type === 'text') {
          addMessage('assistant', block.text, null, timestamp);
        } else if (block.type === 'tool_use') {
          addMessage('tool', `Using tool: ${block.name}`, {
            name: block.name,
            input: block.input,
            id: block.id
          }, timestamp);
        }
      }
    }
  }
}

function addMessage(type, content, metadata = null, timestamp = null) {
  const message = {
    id: Date.now() + Math.random(),
    type,
    content,
    metadata,
    timestamp: timestamp || new Date().toISOString()
  };
  processState.messages.push(message);
  broadcast({ type: 'message', data: message });
}

// Get current state
app.get('/state', (req, res) => {
  res.json(processState);
});

app.listen(PORT, () => {
  console.log(`Claude Code Monitor running at http://localhost:${PORT}`);
  console.log(`Watching for sessions in: ${PROJECTS_DIR}`);
});
