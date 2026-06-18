const express = require('express');
const app = express();
const http = require('http').createServer(app);
const io = require('socket.io')(http);

let posts = [];

app.use(express.static(__dirname));

// Route to serve index.html
app.get('/', (req, res) => {
    res.sendFile(__dirname + '/index.html');
});

io.on('connection', (socket) => {
    // Send existing posts to the user who just connected
    socket.emit('init', posts);

    socket.on('newPost', (post) => {
        posts.unshift(post);
        io.emit('updatePosts', posts); // Broadcast new state
    });

    socket.on('deletePost', (id) => {
        // Filter the array to remove only the post with the matching ID
        posts = posts.filter(post => post.id !== id);
        io.emit('updatePosts', posts); // Broadcast the fresh, filtered list
    });
});

http.listen(3000, '0.0.0.0', () => console.log('Server running on http://localhost:3000'));