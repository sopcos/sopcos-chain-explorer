document.addEventListener('DOMContentLoaded', () => {
    fetchBlocks();
    connectWebSocket();
});

function fetchBlocks() {
    fetch('/api/blocks')
        .then(response => response.json())
        .then(data => {
            // API returns blocks oldest to newest (based on cache append)
            // Reverse to show newest first
            const blocks = data.reverse();
            const tbody = document.getElementById('block-table-body');
            tbody.innerHTML = '';

            blocks.forEach(block => {
                tbody.appendChild(createBlockRow(block));
            });

            if (blocks.length > 0) {
                updateHeight(blocks[0].height);
            }
        })
        .catch(err => console.error('Error fetching blocks:', err));
}

function connectWebSocket() {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${protocol}//${window.location.host}/ws`;
    const socket = new WebSocket(wsUrl);

    socket.onopen = () => {
        console.log('Connected to WebSocket');
    };

    socket.onmessage = (event) => {
        try {
            const block = JSON.parse(event.data);
            handleNewBlock(block);
        } catch (e) {
            console.error('Error parsing WebSocket message:', e);
        }
    };

    socket.onclose = () => {
        console.log('WebSocket disconnected. Reconnecting in 3s...');
        setTimeout(connectWebSocket, 3000);
    };

    socket.onerror = (error) => {
        console.error('WebSocket error:', error);
        socket.close();
    };
}

function handleNewBlock(block) {
    const tbody = document.getElementById('block-table-body');
    const row = createBlockRow(block);
    
    // Add flash effect
    row.classList.add('flash');
    
    // Prepend to table
    tbody.insertBefore(row, tbody.firstChild);

    // Maintain max 10 rows
    if (tbody.children.length > 10) {
        tbody.removeChild(tbody.lastChild);
    }

    updateHeight(block.height);

    // Remove flash class after animation
    setTimeout(() => {
        row.classList.remove('flash');
    }, 1000);
}

function createBlockRow(block) {
    const tr = document.createElement('tr');
    const txCount = block.tx_count !== undefined ? block.tx_count : (block.transactions ? block.transactions.length : 0);
    
    tr.innerHTML = `
        <td>${block.height}</td>
        <td class="hash"><a href="/block?height=${block.height}">${truncateHash(block.hash)}</a></td>
        <td>${txCount}</td>
        <td>${formatTimestamp(block.timestamp)}</td>
    `;
    return tr;
}

function updateHeight(height) {
    const el = document.getElementById('latest-height');
    if (el) el.textContent = height;
}

function truncateHash(hash) {
    if (!hash || hash.length <= 12) return hash;
    return `${hash.substring(0, 6)}...${hash.substring(hash.length - 6)}`;
}

function formatTimestamp(timestamp) {
    const date = new Date(timestamp * 1000);
    return date.toLocaleTimeString('en-US', { hour12: false });
}