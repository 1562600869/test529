package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type Stroke struct {
	ID        int64   `json:"id"`
	Type      string  `json:"type"`
	X1        float64 `json:"x1,omitempty"`
	Y1        float64 `json:"y1,omitempty"`
	X2        float64 `json:"x2,omitempty"`
	Y2        float64 `json:"y2,omitempty"`
	Color     string  `json:"color,omitempty"`
	LineWidth float64 `json:"lineWidth,omitempty"`
	Eraser    bool    `json:"eraser,omitempty"`
}

var (
	db          *sql.DB
	broadcastCh = make(chan Stroke, 100)
	mu          sync.Mutex
	clients     = make(map[chan Stroke]bool)
)

func main() {
	var err error
	db, err = sql.Open("sqlite3", "./whiteboard.db")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS strokes (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			type TEXT NOT NULL DEFAULT 'stroke',
			x1 REAL NOT NULL DEFAULT 0,
			y1 REAL NOT NULL DEFAULT 0,
			x2 REAL NOT NULL DEFAULT 0,
			y2 REAL NOT NULL DEFAULT 0,
			color TEXT NOT NULL DEFAULT '',
			line_width REAL NOT NULL DEFAULT 0,
			eraser INTEGER NOT NULL DEFAULT 0
		)
	`)
	if err != nil {
		log.Fatal(err)
	}

	go broadcastStrokes()

	http.HandleFunc("/", handleIndex)
	http.HandleFunc("/api/strokes", handleStrokes)
	http.HandleFunc("/api/strokes/add", handleAddStroke)
	http.HandleFunc("/api/strokes/clear", handleClear)
	http.HandleFunc("/api/stream", handleStream)

	fmt.Println("Server running at http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func handleIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write([]byte(htmlContent))
}

func handleStrokes(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	rows, err := db.Query("SELECT id, type, x1, y1, x2, y2, color, line_width, eraser FROM strokes ORDER BY id ASC")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	var strokes []Stroke
	for rows.Next() {
		var s Stroke
		var eraserInt int
		err := rows.Scan(&s.ID, &s.Type, &s.X1, &s.Y1, &s.X2, &s.Y2, &s.Color, &s.LineWidth, &eraserInt)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		s.Eraser = eraserInt == 1
		strokes = append(strokes, s)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(strokes)
}

func handleAddStroke(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var s Stroke
	if err := json.NewDecoder(r.Body).Decode(&s); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	s.Type = "stroke"

	eraserInt := 0
	if s.Eraser {
		eraserInt = 1
	}

	res, err := db.Exec(
		"INSERT INTO strokes (type, x1, y1, x2, y2, color, line_width, eraser) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
		s.Type, s.X1, s.Y1, s.X2, s.Y2, s.Color, s.LineWidth, eraserInt,
	)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	s.ID, _ = res.LastInsertId()

	broadcastCh <- s

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s)
}

func handleClear(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	res, err := db.Exec("INSERT INTO strokes (type) VALUES ('clear')")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	clearID, _ := res.LastInsertId()

	_, err = db.Exec("DELETE FROM strokes WHERE id < ?", clearID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	clearStroke := Stroke{ID: clearID, Type: "clear"}
	broadcastCh <- clearStroke

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(clearStroke)
}

func handleStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming not supported", http.StatusInternalServerError)
		return
	}

	sinceID := int64(0)
	if sinceStr := r.URL.Query().Get("since"); sinceStr != "" {
		if id, err := strconv.ParseInt(sinceStr, 10, 64); err == nil {
			sinceID = id
		}
	}

	rows, err := db.Query(
		"SELECT id, type, x1, y1, x2, y2, color, line_width, eraser FROM strokes WHERE id > ? ORDER BY id ASC",
		sinceID,
	)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var newStrokes []Stroke
	for rows.Next() {
		var s Stroke
		var eraserInt int
		rows.Scan(&s.ID, &s.Type, &s.X1, &s.Y1, &s.X2, &s.Y2, &s.Color, &s.LineWidth, &eraserInt)
		s.Eraser = eraserInt == 1
		newStrokes = append(newStrokes, s)
	}
	rows.Close()

	if len(newStrokes) > 0 {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(newStrokes)
		return
	}

	ch := make(chan Stroke, 10)
	mu.Lock()
	clients[ch] = true
	mu.Unlock()

	defer func() {
		mu.Lock()
		delete(clients, ch)
		mu.Unlock()
		close(ch)
	}()

	timeout := time.After(30 * time.Second)

	var bufferedStrokes []Stroke
	for {
		select {
		case s := <-ch:
			if s.ID > sinceID || s.Type == "clear" {
				bufferedStrokes = append(bufferedStrokes, s)
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(bufferedStrokes)
				flusher.Flush()
				return
			}
		case <-timeout:
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode([]Stroke{})
			flusher.Flush()
			return
		case <-r.Context().Done():
			return
		}
	}
}

func broadcastStrokes() {
	for s := range broadcastCh {
		mu.Lock()
		for ch := range clients {
			select {
			case ch <- s:
			default:
			}
		}
		mu.Unlock()
	}
}

const htmlContent = `<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>在线白板</title>
<style>
* { margin: 0; padding: 0; box-sizing: border-box; }
body { 
    font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
    background: #f0f2f5;
    display: flex;
    flex-direction: column;
    height: 100vh;
    overflow: hidden;
}
.toolbar {
    background: #fff;
    padding: 12px 20px;
    display: flex;
    align-items: center;
    gap: 16px;
    border-bottom: 1px solid #e0e0e0;
    box-shadow: 0 2px 4px rgba(0,0,0,0.05);
    flex-wrap: wrap;
}
.tool-group {
    display: flex;
    align-items: center;
    gap: 8px;
}
.tool-group label {
    font-size: 14px;
    color: #666;
}
button {
    padding: 8px 16px;
    border: none;
    border-radius: 6px;
    cursor: pointer;
    font-size: 14px;
    transition: all 0.2s;
    background: #e8eaed;
    color: #333;
}
button:hover {
    background: #dadce0;
}
button.active {
    background: #1a73e8;
    color: #fff;
}
button.clear-btn {
    background: #ea4335;
    color: #fff;
}
button.clear-btn:hover {
    background: #d33828;
}
input[type="color"] {
    width: 36px;
    height: 36px;
    border: 2px solid #e0e0e0;
    border-radius: 6px;
    cursor: pointer;
    padding: 0;
}
input[type="range"] {
    width: 100px;
    cursor: pointer;
}
.color-options {
    display: flex;
    gap: 6px;
}
.color-dot {
    width: 28px;
    height: 28px;
    border-radius: 50%;
    cursor: pointer;
    border: 2px solid transparent;
    transition: transform 0.15s;
}
.color-dot:hover {
    transform: scale(1.1);
}
.color-dot.active {
    border-color: #1a73e8;
    transform: scale(1.15);
}
.size-indicator {
    display: inline-block;
    width: 30px;
    text-align: center;
    font-size: 13px;
    color: #666;
    font-weight: 500;
}
.canvas-container {
    flex: 1;
    position: relative;
    overflow: auto;
    background: #fff;
}
canvas {
    display: block;
    cursor: crosshair;
    background: #fff;
    position: absolute;
    top: 0;
    left: 0;
}
.status {
    position: fixed;
    bottom: 10px;
    right: 10px;
    background: rgba(0,0,0,0.6);
    color: #fff;
    padding: 6px 12px;
    border-radius: 12px;
    font-size: 12px;
}
.status.connected {
    background: rgba(52, 168, 83, 0.85);
}
.status.syncing {
    background: rgba(251, 188, 5, 0.85);
}
</style>
</head>
<body>
<div class="toolbar">
    <div class="tool-group">
        <button id="pen-btn" class="active">✏️ 画笔</button>
        <button id="eraser-btn">🧽 橡皮擦</button>
    </div>
    
    <div class="tool-group">
        <label>颜色:</label>
        <div class="color-options" id="color-options">
            <div class="color-dot active" data-color="#000000" style="background:#000000"></div>
            <div class="color-dot" data-color="#ea4335" style="background:#ea4335"></div>
            <div class="color-dot" data-color="#fbbc05" style="background:#fbbc05"></div>
            <div class="color-dot" data-color="#34a853" style="background:#34a853"></div>
            <div class="color-dot" data-color="#1a73e8" style="background:#1a73e8"></div>
            <div class="color-dot" data-color="#9334e8" style="background:#9334e8"></div>
        </div>
        <input type="color" id="color-picker" value="#000000" title="自定义颜色">
    </div>
    
    <div class="tool-group">
        <label>粗细:</label>
        <input type="range" id="line-width" min="1" max="50" value="3">
        <span class="size-indicator" id="size-value">3</span>
    </div>
    
    <div class="tool-group" style="margin-left: auto;">
        <button id="clear-btn" class="clear-btn">🗑️ 清空画布</button>
    </div>
</div>

<div class="canvas-container" id="canvas-container">
    <canvas id="board"></canvas>
</div>

<div class="status" id="status">连接中...</div>

<script>
(() => {
    const canvas = document.getElementById('board');
    const ctx = canvas.getContext('2d');
    const container = document.getElementById('canvas-container');
    
    let isDrawing = false;
    let lastX = 0;
    let lastY = 0;
    let currentColor = '#000000';
    let lineWidth = 3;
    let isEraser = false;
    let lastProcessedID = 0;
    let pendingStrokes = [];
    let isSyncing = false;
    
    function resizeCanvas() {
        const w = Math.max(window.innerWidth, 1920);
        const h = Math.max(window.innerHeight - 70, 1080);
        const tempCanvas = document.createElement('canvas');
        const tempCtx = tempCanvas.getContext('2d');
        tempCanvas.width = canvas.width;
        tempCanvas.height = canvas.height;
        if (canvas.width > 0) {
            tempCtx.drawImage(canvas, 0, 0);
        }
        canvas.width = w;
        canvas.height = h;
        ctx.lineCap = 'round';
        ctx.lineJoin = 'round';
        if (tempCanvas.width > 0) {
            ctx.drawImage(tempCanvas, 0, 0);
        }
    }
    
    resizeCanvas();
    window.addEventListener('resize', resizeCanvas);
    
    function setStatus(text, type) {
        const el = document.getElementById('status');
        el.textContent = text;
        el.className = 'status ' + (type || '');
    }
    
    function drawStroke(s) {
        if (s.type && s.type !== 'stroke') return;
        ctx.beginPath();
        if (s.eraser) {
            ctx.strokeStyle = '#ffffff';
            ctx.lineWidth = s.lineWidth;
            ctx.globalCompositeOperation = 'destination-out';
        } else {
            ctx.strokeStyle = s.color;
            ctx.lineWidth = s.lineWidth;
            ctx.globalCompositeOperation = 'source-over';
        }
        ctx.moveTo(s.x1, s.y1);
        ctx.lineTo(s.x2, s.y2);
        ctx.stroke();
        ctx.globalCompositeOperation = 'source-over';
    }
    
    async function loadAllStrokes() {
        try {
            setStatus('加载中...', 'syncing');
            const res = await fetch('/api/strokes');
            const strokes = await res.json();
            ctx.clearRect(0, 0, canvas.width, canvas.height);
            lastProcessedID = 0;
            strokes.forEach(s => {
                if (s.type === 'clear') {
                    ctx.clearRect(0, 0, canvas.width, canvas.height);
                } else {
                    drawStroke(s);
                }
                if (s.id > lastProcessedID) {
                    lastProcessedID = s.id;
                }
            });
            setStatus('已连接', 'connected');
        } catch (e) {
            setStatus('加载失败', '');
            setTimeout(loadAllStrokes, 2000);
        }
    }
    
    async function sendStroke(stroke) {
        pendingStrokes.push(stroke);
        if (isSyncing) return;
        isSyncing = true;
        while (pendingStrokes.length > 0) {
            const s = pendingStrokes.shift();
            try {
                await fetch('/api/strokes/add', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(s)
                });
            } catch (e) {
                pendingStrokes.unshift(s);
                break;
            }
        }
        isSyncing = false;
    }
    
    function startDrawing(e) {
        isDrawing = true;
        const rect = canvas.getBoundingClientRect();
        lastX = e.clientX - rect.left + canvas.offsetLeft;
        lastY = e.clientY - rect.top + canvas.offsetTop;
    }
    
    function draw(e) {
        if (!isDrawing) return;
        const rect = canvas.getBoundingClientRect();
        const x = e.clientX - rect.left + canvas.offsetLeft;
        const y = e.clientY - rect.top + canvas.offsetTop;
        
        const stroke = {
            x1: lastX, y1: lastY,
            x2: x, y2: y,
            color: currentColor,
            lineWidth: lineWidth,
            eraser: isEraser
        };
        
        drawStroke(stroke);
        sendStroke(stroke);
        
        lastX = x;
        lastY = y;
    }
    
    function stopDrawing() {
        isDrawing = false;
    }
    
    canvas.addEventListener('mousedown', startDrawing);
    canvas.addEventListener('mousemove', draw);
    canvas.addEventListener('mouseup', stopDrawing);
    canvas.addEventListener('mouseout', stopDrawing);
    
    canvas.addEventListener('touchstart', (e) => {
        e.preventDefault();
        const touch = e.touches[0];
        startDrawing({ clientX: touch.clientX, clientY: touch.clientY });
    });
    
    canvas.addEventListener('touchmove', (e) => {
        e.preventDefault();
        const touch = e.touches[0];
        draw({ clientX: touch.clientX, clientY: touch.clientY });
    });
    
    canvas.addEventListener('touchend', stopDrawing);
    
    document.getElementById('pen-btn').addEventListener('click', () => {
        isEraser = false;
        document.getElementById('pen-btn').classList.add('active');
        document.getElementById('eraser-btn').classList.remove('active');
        canvas.style.cursor = 'crosshair';
    });
    
    document.getElementById('eraser-btn').addEventListener('click', () => {
        isEraser = true;
        document.getElementById('eraser-btn').classList.add('active');
        document.getElementById('pen-btn').classList.remove('active');
        canvas.style.cursor = 'cell';
    });
    
    document.querySelectorAll('.color-dot').forEach(dot => {
        dot.addEventListener('click', () => {
            currentColor = dot.dataset.color;
            document.getElementById('color-picker').value = currentColor;
            document.querySelectorAll('.color-dot').forEach(d => d.classList.remove('active'));
            dot.classList.add('active');
            if (isEraser) {
                document.getElementById('pen-btn').click();
            }
        });
    });
    
    document.getElementById('color-picker').addEventListener('input', (e) => {
        currentColor = e.target.value;
        document.querySelectorAll('.color-dot').forEach(d => d.classList.remove('active'));
        if (isEraser) {
            document.getElementById('pen-btn').click();
        }
    });
    
    document.getElementById('line-width').addEventListener('input', (e) => {
        lineWidth = parseInt(e.target.value);
        document.getElementById('size-value').textContent = lineWidth;
    });
    
    document.getElementById('clear-btn').addEventListener('click', async () => {
        if (!confirm('确定要清空画布吗？此操作不可撤销。')) return;
        try {
            const res = await fetch('/api/strokes/clear', { method: 'POST' });
            const result = await res.json();
            ctx.clearRect(0, 0, canvas.width, canvas.height);
            lastProcessedID = result.id;
        } catch (e) {
            alert('清空失败，请重试');
        }
    });
    
    async function pollUpdates() {
        try {
            const res = await fetch('/api/stream?since=' + lastProcessedID);
            const strokes = await res.json();
            strokes.forEach(s => {
                if (s.type === 'clear') {
                    ctx.clearRect(0, 0, canvas.width, canvas.height);
                    lastProcessedID = s.id;
                } else if (s.id > lastProcessedID) {
                    drawStroke(s);
                    lastProcessedID = s.id;
                }
            });
            setStatus('已连接', 'connected');
        } catch (e) {
            setStatus('连接中断，重连中...', '');
            await new Promise(r => setTimeout(r, 1000));
        }
        pollUpdates();
    }
    
    loadAllStrokes();
    setTimeout(pollUpdates, 500);
})();
</script>
</body>
</html>
`
