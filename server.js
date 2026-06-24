const express = require('express');
const path = require('path');
const fs = require('fs');
const app = express();
const http = require('http').createServer(app);
const io = require('socket.io')(http, {
    maxHttpBufferSize: 1e7 // 10MB — was hitting the 1MB default with image uploads
});

const DB_DIR = path.join(__dirname, 'db');
const DATA_FILE = path.join(DB_DIR, 'data.json');   // chat rooms / history
const POST_FILE = path.join(DB_DIR, 'post.json');   // feed posts
const USER_FILE = path.join(DB_DIR, 'user.json');   // persistent user records
const UPLOADS_DIR = path.join(__dirname, 'public', 'uploads');

// Ensure folders exist
if (!fs.existsSync(DB_DIR)) fs.mkdirSync(DB_DIR, { recursive: true });
if (!fs.existsSync(UPLOADS_DIR)) fs.mkdirSync(UPLOADS_DIR, { recursive: true });

// ---------- Generic JSON file helpers ----------
function loadJSON(filePath, fallback) {
    try {
        if (fs.existsSync(filePath)) {
            return JSON.parse(fs.readFileSync(filePath, 'utf-8'));
        }
    } catch (err) {
        console.error(`Failed to load ${filePath}, using fallback:`, err.message);
    }
    return fallback;
}

function saveJSON(filePath, data) {
    fs.writeFile(filePath, JSON.stringify(data, null, 2), (err) => {
        if (err) console.error(`Failed to save ${filePath}:`, err.message);
    });
}

// ---------- Load existing state ----------
let posts = loadJSON(POST_FILE, []);
let users = loadJSON(USER_FILE, {}); // { userId: { name, ... } } — scaffolding for later use

const roomHistories = loadJSON(DATA_FILE, {});
const rooms = {};
for (const [roomId, history] of Object.entries(roomHistories)) {
    rooms[roomId] = { users: {}, history };
}

// ---------- Debounced saves (separate timers so one busy file doesn't delay another) ----------
let dataSaveTimeout = null;
function saveRoomData() {
    clearTimeout(dataSaveTimeout);
    dataSaveTimeout = setTimeout(() => {
        const payload = Object.fromEntries(
            Object.entries(rooms).map(([roomId, room]) => [roomId, room.history])
        );
        saveJSON(DATA_FILE, payload);
    }, 300);
}

let postSaveTimeout = null;
function savePosts() {
    clearTimeout(postSaveTimeout);
    postSaveTimeout = setTimeout(() => {
        saveJSON(POST_FILE, posts);
    }, 300);
}

let userSaveTimeout = null;
function saveUsers() {
    clearTimeout(userSaveTimeout);
    userSaveTimeout = setTimeout(() => {
        saveJSON(USER_FILE, users);
    }, 300);
}

// ---------- Image helpers ----------
function saveImageToDisk(dataUrl, postId) {
    if (!dataUrl || !dataUrl.startsWith('data:image/')) return null;

    const match = dataUrl.match(/^data:image\/(\w+);base64,(.+)$/);
    if (!match) return null;

    const ext = match[1] === 'jpeg' ? 'jpg' : match[1];
    const base64Data = match[2];
    const filename = `${postId}.${ext}`;
    const filepath = path.join(UPLOADS_DIR, filename);

    try {
        fs.writeFileSync(filepath, Buffer.from(base64Data, 'base64'));
        return `/uploads/${filename}`;
    } catch (err) {
        console.error('Failed to save image:', err.message);
        return null;
    }
}

function deleteImageFile(imagePath) {
    if (!imagePath) return;
    const filepath = path.join(__dirname, 'public', imagePath);
    fs.unlink(filepath, (err) => {
        if (err && err.code !== 'ENOENT') console.error('Failed to delete image:', err.message);
    });
}

function scheduleRoomCleanup(roomId) {
    setTimeout(() => {
        const room = rooms[roomId];
        if (room && Object.keys(room.users).length === 0) {
            delete rooms[roomId];
            saveRoomData();
            console.log(`Room ${roomId} stayed empty — deleted.`);
        }
    }, 60000); // 1 minute grace period
}

// Every room loaded from disk has zero connected users right after a restart
// (old socket connections are gone). If nobody reconnects within the grace
// period, purge it — otherwise these would sit in data.json forever.
for (const roomId of Object.keys(rooms)) {
    scheduleRoomCleanup(roomId);
}

app.use(express.static(path.join(__dirname, 'public')));

app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

io.on('connection', (socket) => {

// user 
    socket.on('saveUser', (user) => {
    if (!user || !user.userId || !user.name) return;

    const existing = users[user.userId] || {};
    let imagePath = existing.image || null;

    // Only re-save the image if a new one was sent (avoids re-writing on every login)
    if (user.image && user.image.startsWith('data:image/')) {
        const newImagePath = saveImageToDisk(user.image, `user-${user.userId}`);
        if (newImagePath) {
            if (existing.image) deleteImageFile(existing.image);
            imagePath = newImagePath;
        }
    }

    users[user.userId] = {
        name: user.name,
        image: imagePath,
        lastSeen: Date.now(),
    };

    saveUsers();
    socket.emit('userSaved', users[user.userId]);
});

    // ---------- Chat rooms ----------
    socket.on('join_room', ({ roomId, name, userId }) => {
        socket.join(roomId);
        socket.data.roomId = roomId;
        socket.data.name = name;
        socket.data.userId = userId;

        if (!rooms[roomId]) {
            rooms[roomId] = { users: {}, history: [] };
        }
        rooms[roomId].users[socket.id] = name;

        // Send existing message history only to the user who just joined
        socket.emit('chat_history', rooms[roomId].history);

        // Notify everyone else in the room
        socket.to(roomId).emit('user_joined', { name });

        console.log(`${name} (${socket.id}) joined room ${roomId}`);
    });

    socket.on('chat_message', ({ id, roomId, name, text, userId, image }) => {
    if (!roomId || !text) return;

    const payload = { id, name, text, image: image || null, socketId: socket.id, userId, timestamp: Date.now() };

    if (rooms[roomId]) {
        rooms[roomId].history.push(payload);
        if (rooms[roomId].history.length > 200) rooms[roomId].history.shift();
        saveRoomData();
    }

    io.to(roomId).emit('chat_message', payload);
});

socket.on('message_seen', ({ roomId, messageId, viewerId }) => {
    // Broadcast to the room so the original sender's client can update its bubble
    socket.to(roomId).emit('message_seen', { messageId, viewerId });
});

    

    socket.on('typing', ({ roomId, name }) => {
        if (!roomId) return;
        socket.to(roomId).emit('typing', { name });
    });

    socket.on('disconnect', () => {
        const { roomId, name } = socket.data;

        if (roomId && rooms[roomId]) {
            delete rooms[roomId].users[socket.id];
            socket.to(roomId).emit('user_left', { name });

            // Wait a few seconds before deleting — a page refresh disconnects the
            // old socket right before the new one reconnects, so an instant delete
            // would wipe history on every refresh. If still empty after the grace
            // period, the room (and its history) is deleted for good.
            scheduleRoomCleanup(roomId);
        }

        console.log(`Socket disconnected: ${socket.id}`);
    });

    // ---------- Feed / posts ----------
    socket.emit('init', posts);

    socket.on('newPost', (post) => {
    const id = post.id || `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    const imagePath = saveImageToDisk(post.image, id);

    const fullPost = {
        id,
        name: post.name || 'Anonymous',
        profileImage: post.profileImage || null,
        userId: post.userId || null,
        text: post.text || '',
        image: imagePath,
        date: post.date || new Date().toLocaleTimeString(),
        timestamp: Date.now(),
        likedBy: [], // array of userIds who liked this post
    };

    posts.unshift(fullPost);
    io.emit('updatePosts', posts);
    savePosts();
});

socket.on('likePost', ({ id, userId }) => {
    const target = posts.find(post => post.id === id);
    if (!target || !userId) return;

    if (!Array.isArray(target.likedBy)) target.likedBy = [];

    const alreadyLiked = target.likedBy.includes(userId);
    if (alreadyLiked) {
        target.likedBy = target.likedBy.filter(uid => uid !== userId); // unlike
    } else {
        target.likedBy.push(userId); // like
    }

    io.emit('updatePosts', posts);
    savePosts();
});


    socket.on('deletePost', (id) => {
        const target = posts.find(post => post.id === id);
        if (target) deleteImageFile(target.image);
        posts = posts.filter(post => post.id !== id);
        io.emit('updatePosts', posts);
        savePosts();
    });

   
});

// Rooms are deleted immediately on disconnect once empty (see disconnect handler above),
// so no periodic cleanup is needed here.

http.listen(3000, '0.0.0.0', () => console.log('Server running on http://localhost:3000'));

// const express = require('express');
// const path = require('path');
// const fs = require('fs');
// const app = express();
// const http = require('http').createServer(app);
// // const io = require('socket.io')(http);
// const io = require('socket.io')(http, {
//     maxHttpBufferSize: 1e7 // 10MB — was hitting the 1MB default with image uploads
// });

// const DATA_FILE = path.join(__dirname, 'db/data.json');
// const USER = path.join(__dirname, 'db/user.json');
// const POST = path.join(__dirname, 'db/post.json');

// const UPLOADS_DIR = path.join(__dirname, 'public', 'uploads');

// // Ensure uploads folder exists
// if (!fs.existsSync(UPLOADS_DIR)) {
//     fs.mkdirSync(UPLOADS_DIR, { recursive: true });
// }

// // ---------- Persistence helpers ----------
// function loadData() {
//     try {
//         if (fs.existsSync(DATA_FILE)) {
//             const raw = fs.readFileSync(DATA_FILE, 'utf-8');
//             const parsed = JSON.parse(raw);
//             return {
//                 posts: parsed.posts || [],
//                 roomHistories: parsed.roomHistories || {}, // { roomId: [messages] }
//             };
//         }
//     } catch (err) {
//         console.error('Failed to load data.json, starting fresh:', err.message);
//     }
//     return { posts: [], roomHistories: {} };
// }

// let saveTimeout = null;
// function saveData() {
//     // Debounce writes so rapid messages don't hammer the disk
//     clearTimeout(saveTimeout);
//     saveTimeout = setTimeout(() => {
//         const payload = {
//             posts,
//             roomHistories: Object.fromEntries(
//                 Object.entries(rooms).map(([roomId, room]) => [roomId, room.history])
//             ),
//         };
//         fs.writeFile(DATA_FILE, JSON.stringify(payload, null, 2), (err) => {
//             if (err) console.error('Failed to save data.json:', err.message);
//         });
//     }, 300);
// }

// // Save a base64 data URL to disk, return the public path (or null if no image)
// function saveImageToDisk(dataUrl, postId) {
//     if (!dataUrl || !dataUrl.startsWith('data:image/')) return null;

//     const match = dataUrl.match(/^data:image\/(\w+);base64,(.+)$/);
//     if (!match) return null;

//     const ext = match[1] === 'jpeg' ? 'jpg' : match[1];
//     const base64Data = match[2];
//     const filename = `${postId}.${ext}`;
//     const filepath = path.join(UPLOADS_DIR, filename);

//     try {
//         fs.writeFileSync(filepath, Buffer.from(base64Data, 'base64'));
//         return `/uploads/${filename}`; // served as a static file
//     } catch (err) {
//         console.error('Failed to save image:', err.message);
//         return null;
//     }
// }

// function deleteImageFile(imagePath) {
//     if (!imagePath) return;
//     const filepath = path.join(__dirname, 'public', imagePath);
//     fs.unlink(filepath, (err) => {
//         if (err && err.code !== 'ENOENT') console.error('Failed to delete image:', err.message);
//     });
// }

// const loaded = loadData();
// let posts = loaded.posts;

// // rooms: { roomId: { users: {}, history: [...], emptySince } }
// const rooms = {};
// for (const [roomId, history] of Object.entries(loaded.roomHistories)) {
//     rooms[roomId] = { users: {}, history };
// }

// function scheduleRoomCleanup(roomId) {
//     setTimeout(() => {
//         const room = rooms[roomId];
//         if (room && Object.keys(room.users).length === 0) {
//             delete rooms[roomId];
//             saveData();
//             console.log(`Room ${roomId} stayed empty — deleted.`);
//         }
//     }, 60000); // 1 minute grace period
// }

// // Every room loaded from disk has zero connected users right after a restart
// // (old socket connections are gone). If nobody reconnects within the grace
// // period, purge it — otherwise these would sit in data.json forever.
// for (const roomId of Object.keys(rooms)) {
//     scheduleRoomCleanup(roomId);
// }

// app.use(express.static(path.join(__dirname, 'public')));

// app.get('/', (req, res) => {
//     res.sendFile(path.join(__dirname, 'public', 'index.html'));
// });

// io.on('connection', (socket) => {

//     // ---------- Chat rooms ----------
//     socket.on('join_room', ({ roomId, name, userId }) => {
//         socket.join(roomId);
//         socket.data.roomId = roomId;
//         socket.data.name = name;
//         socket.data.userId = userId;

//         if (!rooms[roomId]) {
//             rooms[roomId] = { users: {}, history: [] };
//         }
//         rooms[roomId].users[socket.id] = name;

//         // Send existing message history only to the user who just joined
//         socket.emit('chat_history', rooms[roomId].history);

//         // Notify everyone else in the room
//         socket.to(roomId).emit('user_joined', { name });

//         console.log(`${name} (${socket.id}) joined room ${roomId}`);
//     });

//     socket.on('chat_message', ({ roomId, name, text, userId }) => {
//         if (!roomId || !text) return;

//         const payload = {
//             name,
//             text,
//             socketId: socket.id,
//             userId,
//             timestamp: Date.now(),
//         };

//         if (rooms[roomId]) {
//             rooms[roomId].history.push(payload);
//             if (rooms[roomId].history.length > 200) {
//                 rooms[roomId].history.shift();
//             }
//             saveData();
//         }

//         io.to(roomId).emit('chat_message', payload);
//     });

//     socket.on('typing', ({ roomId, name }) => {
//         if (!roomId) return;
//         socket.to(roomId).emit('typing', { name });
//     });

//     socket.on('disconnect', () => {
//         const { roomId, name } = socket.data;

//         if (roomId && rooms[roomId]) {
//             delete rooms[roomId].users[socket.id];
//             socket.to(roomId).emit('user_left', { name });

//             // Wait a few seconds before deleting — a page refresh disconnects the
//             // old socket right before the new one reconnects, so an instant delete
//             // would wipe history on every refresh. If still empty after the grace
//             // period, the room (and its history) is deleted for good.
//             scheduleRoomCleanup(roomId);
//         }

//         console.log(`Socket disconnected: ${socket.id}`);
//     });

//     // ---------- Feed / posts ----------
//     socket.emit('init', posts);


//    socket.on('newPost', (post) => {
//         const id = post.id || `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
//         const imagePath = saveImageToDisk(post.image, id);

//         const fullPost = {
//             id,
//             name: post.name || 'Anonymous',
//             text: post.text || '',
//             image: imagePath, // now a /uploads/xxx.jpg path, not base64
//             date: post.date || new Date().toLocaleTimeString(),
//             timestamp: Date.now(),
//             likes: 0,
//         };

//         posts.unshift(fullPost);
//         io.emit('updatePosts', posts);
//         saveData();
//     });

    
//     socket.on('deletePost', (id) => {
//         const target = posts.find(post => post.id === id);
//         if (target) deleteImageFile(target.image);
//         posts = posts.filter(post => post.id !== id);
//         io.emit('updatePosts', posts);
//         saveData();
//     });

//     socket.on('likePost', (id) => {
//         const target = posts.find(post => post.id === id);
//         if (target) {
//             target.likes = (target.likes || 0) + 1;
//             io.emit('updatePosts', posts);
//             saveData();
//         }
//     });
// });

// // Rooms are deleted immediately on disconnect once empty (see disconnect handler above),
// // so no periodic cleanup is needed here.

// http.listen(3000, '0.0.0.0', () => console.log('Server running on http://localhost:3000'));










































































// const express = require('express');
// const path = require('path');
// const fs = require('fs');
// const app = express();
// const http = require('http').createServer(app);
// const io = require('socket.io')(http);

// const DATA_FILE = path.join(__dirname, 'data.json');

// // ---------- Persistence helpers ----------
// function loadData() {
//     try {
//         if (fs.existsSync(DATA_FILE)) {
//             const raw = fs.readFileSync(DATA_FILE, 'utf-8');
//             const parsed = JSON.parse(raw);
//             return {
//                 posts: parsed.posts || [],
//                 roomHistories: parsed.roomHistories || {}, // { roomId: [messages] }
//             };
//         }
//     } catch (err) {
//         console.error('Failed to load data.json, starting fresh:', err.message);
//     }
//     return { posts: [], roomHistories: {} };
// }

// let saveTimeout = null;
// function saveData() {
//     // Debounce writes so rapid messages don't hammer the disk
//     clearTimeout(saveTimeout);
//     saveTimeout = setTimeout(() => {
//         const payload = {
//             posts,
//             roomHistories: Object.fromEntries(
//                 Object.entries(rooms).map(([roomId, room]) => [roomId, room.history])
//             ),
//         };
//         fs.writeFile(DATA_FILE, JSON.stringify(payload, null, 2), (err) => {
//             if (err) console.error('Failed to save data.json:', err.message);
//         });
//     }, 300);
// }

// const loaded = loadData();
// let posts = loaded.posts;

// // rooms: { roomId: { users: {}, history: [...], emptySince } }
// const rooms = {};
// for (const [roomId, history] of Object.entries(loaded.roomHistories)) {
//     rooms[roomId] = { users: {}, history };
// }

// app.use(express.static(path.join(__dirname, 'public')));

// app.get('/', (req, res) => {
//     res.sendFile(path.join(__dirname, 'public', 'index.html'));
// });

// io.on('connection', (socket) => {

//     // ---------- Chat rooms ----------
//     socket.on('join_room', ({ roomId, name, userId }) => {
//         socket.join(roomId);
//         socket.data.roomId = roomId;
//         socket.data.name = name;
//         socket.data.userId = userId;

//         if (!rooms[roomId]) {
//             rooms[roomId] = { users: {}, history: [] };
//         }
//         rooms[roomId].users[socket.id] = name;

//         // Send existing message history only to the user who just joined
//         socket.emit('chat_history', rooms[roomId].history);

//         // Notify everyone else in the room
//         socket.to(roomId).emit('user_joined', { name });

//         console.log(`${name} (${socket.id}) joined room ${roomId}`);
//     });

//     socket.on('chat_message', ({ roomId, name, text, userId }) => {
//         if (!roomId || !text) return;

//         const payload = {
//             name,
//             text,
//             socketId: socket.id,
//             userId,
//             timestamp: Date.now(),
//         };

//         if (rooms[roomId]) {
//             rooms[roomId].history.push(payload);
//             if (rooms[roomId].history.length > 200) {
//                 rooms[roomId].history.shift();
//             }
//             saveData();
//         }

//         io.to(roomId).emit('chat_message', payload);
//     });

//     socket.on('typing', ({ roomId, name }) => {
//         if (!roomId) return;
//         socket.to(roomId).emit('typing', { name });
//     });

//     socket.on('disconnect', () => {
//         const { roomId, name } = socket.data;

//         if (roomId && rooms[roomId]) {
//             delete rooms[roomId].users[socket.id];
//             socket.to(roomId).emit('user_left', { name });

//             // Wait a few seconds before deleting — a page refresh disconnects the
//             // old socket right before the new one reconnects, so an instant delete
//             // would wipe history on every refresh. If still empty after the grace
//             // period, the room (and its history) is deleted for good.
//             const roomIdToCheck = roomId;
//             setTimeout(() => {
//                 const room = rooms[roomIdToCheck];
//                 if (room && Object.keys(room.users).length === 0) {
//                     delete rooms[roomIdToCheck];
//                     saveData();
//                     console.log(`Room ${roomIdToCheck} stayed empty — deleted.`);
//                 }
//             }, 30000);
//         }

//         console.log(`Socket disconnected: ${socket.id}`);
//     });

//     // ---------- Feed / posts ----------
//     socket.emit('init', posts);

//     socket.on('newPost', (post) => {
//         const fullPost = {
//             id: post.id || `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
//             name: post.name || 'Anonymous',
//             text: post.text || '',
//             likes: 0,
//             timestamp: Date.now(),
//         };

//         posts.unshift(fullPost);
//         io.emit('updatePosts', posts);
//         saveData();
//     });

//     socket.on('deletePost', (id) => {
//         posts = posts.filter(post => post.id !== id);
//         io.emit('updatePosts', posts);
//         saveData();
//     });

//     socket.on('likePost', (id) => {
//         const target = posts.find(post => post.id === id);
//         if (target) {
//             target.likes = (target.likes || 0) + 1;
//             io.emit('updatePosts', posts);
//             saveData();
//         }
//     });
// });

// // Rooms are deleted immediately on disconnect once empty (see disconnect handler above),
// // so no periodic cleanup is needed here.

// http.listen(3000, '0.0.0.0', () => console.log('Server running on http://localhost:3000'));


// const express = require('express');
// const path = require('path');
// const app = express();
// const http = require('http').createServer(app);
// const io = require('socket.io')(http);
 
// let posts = [];
// const rooms = {}; // { roomId: { users: { socketId: name } } }
 
// app.use(express.static(path.join(__dirname, 'public')));
 
// // Route to serve index.html
// app.get('/', (req, res) => {
//     res.sendFile(path.join(__dirname, 'public', 'index.html'));
// });
 
// io.on('connection', (socket) => {
 
//     // ---------- Chat rooms ----------
//     socket.on('join_room', ({ roomId, name }) => {
//         socket.join(roomId);
//         socket.data.roomId = roomId;
//         socket.data.name = name;
 
//         if (!rooms[roomId]) {
//             rooms[roomId] = { users: {} };
//         }
//         rooms[roomId].users[socket.id] = name;
 
//         // Notify everyone else in the room
//         socket.to(roomId).emit('user_joined', { name });
 
//         console.log(`${name} (${socket.id}) joined room ${roomId}`);
//     });
 
//     socket.on('chat_message', ({ roomId, name, text }) => {
//         if (!roomId || !text) return;
 
//         const payload = {
//             name,
//             text,
//             socketId: socket.id,
//             timestamp: Date.now(),
//         };
 
//         // Broadcast to everyone in the room, including sender
//         // (sender uses socketId to render their own message differently)
//         io.to(roomId).emit('chat_message', payload);
//     });
 
//     socket.on('typing', ({ roomId, name }) => {
//         if (!roomId) return;
//         socket.to(roomId).emit('typing', { name });
//     });
 
//     socket.on('disconnect', () => {
//         const { roomId, name } = socket.data;
 
//         if (roomId && rooms[roomId]) {
//             delete rooms[roomId].users[socket.id];
 
//             socket.to(roomId).emit('user_left', { name });
 
//             // Clean up empty rooms
//             if (Object.keys(rooms[roomId].users).length === 0) {
//                 delete rooms[roomId];
//             }
//         }
 
//         console.log(`Socket disconnected: ${socket.id}`);
//     });
 
//     // ---------- Feed / posts ----------
 
//     // Send existing posts to the user who just connected
//     socket.emit('init', posts);
 
//     socket.on('newPost', (post) => {
//         // Make sure every post has an id and a timestamp, even if the client forgot
//         const fullPost = {
//             id: post.id || `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
//             name: post.name || 'Anonymous',
//             text: post.text || '',
//             likes: 0,
//             timestamp: Date.now(),
//         };
 
//         posts.unshift(fullPost);
//         io.emit('updatePosts', posts); // Broadcast new state
//     });
 
//     socket.on('deletePost', (id) => {
//         // Filter the array to remove only the post with the matching ID
//         posts = posts.filter(post => post.id !== id);
//         io.emit('updatePosts', posts); // Broadcast the fresh, filtered list
//     });
 
//     socket.on('likePost', (id) => {
//         const target = posts.find(post => post.id === id);
//         if (target) {
//             target.likes = (target.likes || 0) + 1;
//             io.emit('updatePosts', posts);
//         }
//     });
// });
 
// http.listen(3000, '0.0.0.0', () => console.log('Server running on http://localhost:3000'));

// const express = require('express');
// const app = express();
// const http = require('http').createServer(app);
// const io = require('socket.io')(http);

// let posts = [];

// // app.use(express.static(__dirname));
// app.use(express.static(path.join(__dirname, 'public')));

// // Route to serve index.html
// app.get('/', (req, res) => {
//     res.sendFile(__dirname + 'index.html');
// });


// io.on('connection', (socket) => {

//       socket.on('join_room', ({ roomId, name }) => {
//         socket.join(roomId);
//         socket.data.roomId = roomId;
//         socket.data.name = name;
 
//         if (!rooms[roomId]) {
//             rooms[roomId] = { users: {} };
//         }
//         rooms[roomId].users[socket.id] = name;
 
//         // Notify everyone else in the room
//         socket.to(roomId).emit('user_joined', { name });
 
//         console.log(`${name} (${socket.id}) joined room ${roomId}`);
//     });
 
//     socket.on('chat_message', ({ roomId, name, text }) => {
//         if (!roomId || !text) return;
 
//         const payload = {
//             name,
//             text,
//             socketId: socket.id,
//             timestamp: Date.now(),
//         };
 
//         // Broadcast to everyone in the room, including sender
//         // (sender uses socketId to render their own message differently)
//         io.to(roomId).emit('chat_message', payload);
//     });
 
//     socket.on('typing', ({ roomId, name }) => {
//         if (!roomId) return;
//         socket.to(roomId).emit('typing', { name });
//     });
 
//     socket.on('disconnect', () => {
//         const { roomId, name } = socket.data;
 
//         if (roomId && rooms[roomId]) {
//             delete rooms[roomId].users[socket.id];
 
//             socket.to(roomId).emit('user_left', { name });
 
//             // Clean up empty rooms
//             if (Object.keys(rooms[roomId].users).length === 0) {
//                 delete rooms[roomId];
//             }
//         }
 
//         console.log(`Socket disconnected: ${socket.id}`);
//     });



//     // Send existing posts to the user who just connected
//     socket.emit('init', posts);

//     socket.on('newPost', (post) => {
//         posts.unshift(post);
//         io.emit('updatePosts', posts); // Broadcast new state
//     });

//     socket.on('deletePost', (id) => {
//         // Filter the array to remove only the post with the matching ID
//         posts = posts.filter(post => post.id !== id);
//         io.emit('updatePosts', posts); // Broadcast the fresh, filtered list
//     });
// });

// http.listen(3000, '0.0.0.0', () => console.log('Server running on http://localhost:3000'));