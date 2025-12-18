
import os
from flask import Flask, render_template_string

app = Flask(__name__)

# Basic Frontend HTML
HTML_CONTENT = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Mock App - Reliability Demo</title>
    <script src="https://cdn.tailwindcss.com"></script>
    <style>
        .glass { background: rgba(255, 255, 255, 0.1); backdrop-filter: blur(10px); }
    </style>
</head>
<body class="bg-slate-900 text-white min-h-screen flex flex-col items-center p-10">
    <div class="glass p-8 rounded-2xl border border-white/20 w-full max-w-2xl">
        <h1 class="text-3xl font-bold mb-4 bg-gradient-to-r from-blue-400 to-purple-500 bg-clip-text text-transparent">
            Three-Tier Reliability Demo
        </h1>
        <p class="text-slate-400 mb-8 italic">This app simulates real-world failures for the Reliability Advisor to detect.</p>
        
        <div class="space-y-4">
            <button onclick="fetchTasks()" class="px-6 py-3 bg-blue-600 rounded-lg hover:bg-blue-500 transition-all font-semibold mr-2">
                Fetch Data (API Call)
            </button>
            <button onclick="createTask()" class="px-6 py-3 bg-purple-600 rounded-lg hover:bg-purple-500 transition-all font-semibold">
                Write Data (DB Call)
            </button>
        </div>

        <div id="status" class="mt-8 p-4 rounded-lg bg-black/30 border border-white/10 hidden">
            <p id="status-text" class="font-mono text-sm"></p>
        </div>

        <div id="results" class="mt-4 space-y-2"></div>
    </div>

    <script>
        const API_BASE = window.location.origin.replace('frontend', 'backend') + "/api";
        // Note: For simple Cloud Run demo, we'll use a hardcoded or relative logic
        // But for this POC, let's assume the user passes BACKEND_URL env var
        const BACKEND_URL = "{{ backend_url }}";

        async function fetchTasks() {
            const statusDiv = document.getElementById('status');
            const statusText = document.getElementById('status-text');
            const resultsDiv = document.getElementById('results');
            
            statusDiv.classList.remove('hidden');
            statusText.innerText = "Connecting to API...";
            statusText.className = "text-blue-400";
            
            try {
                const start = Date.now();
                const response = await fetch(`${BACKEND_URL}/api/tasks`);
                const duration = (Date.now() - start) / 1000;
                
                if (!response.ok) throw new Error(`HTTP ${response.status}`);
                
                const data = await response.json();
                statusText.innerText = `Success! Response received in ${duration}s`;
                statusText.className = "text-green-400";
                
                resultsDiv.innerHTML = data.tasks.length ? 
                    data.tasks.map(t => `<div class='p-2 bg-white/5 rounded'>${t.title}</div>`).join('') :
                    "<p class='text-slate-500'>No tasks found.</p>";
                    
            } catch (err) {
                statusText.innerText = `Error: ${err.message}`;
                statusText.className = "text-red-400";
            }
        }

        async function createTask() {
            const title = "Manual Task " + Math.floor(Math.random() * 1000);
            try {
                await fetch(`${BACKEND_URL}/api/tasks`, {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({ title })
                });
                alert("Task Created!");
                fetchTasks();
            } catch (err) {
                alert("Failed to create task");
            }
        }
    </script>
</body>
</html>
"""

@app.route("/")
def index():
    backend_url = os.environ.get("BACKEND_URL", "")
    return render_template_string(HTML_CONTENT, backend_url=backend_url)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))
