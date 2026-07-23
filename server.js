const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: true }
});

app.use(express.static(__dirname));

const sessions = new Map();

function genCode() {
  let code;
  do {
    code = Math.floor(100000 + Math.random() * 900000).toString();
  } while (sessions.has(code));
  return code;
}

io.on('connection', (socket) => {
  console.log('客户端连接：', socket.id);

  socket.on('sender:create', (fileInfo) => {
    const code = genCode();
    sessions.set(code, {
      sender: socket.id,
      receivers: [],
      receiverSignals: {}, // 为每个接收方维护独立的信令状态
      fileInfo
    });
    socket.emit('code:created', code);
    console.log('创建取件码：', code, '文件：', fileInfo.name);
  });

  socket.on('sender:reset', (code) => {
    const sess = sessions.get(code);
    if (sess && sess.sender === socket.id) {
      // 通知所有接收方会话已清除
      sess.receivers.forEach(receiverId => {
        const receiverSocket = io.sockets.sockets.get(receiverId);
        if (receiverSocket) {
          receiverSocket.emit('sender:disconnected');
        }
      });
      sessions.delete(code);
      console.log('会话清除（发送方重置）：', code);
    }
  });

  socket.on('receiver:leave', (code) => {
    const sess = sessions.get(code);
    if (sess) {
      const idx = sess.receivers.indexOf(socket.id);
      if (idx !== -1) {
        sess.receivers.splice(idx, 1);
        delete sess.receiverSignals[socket.id];
        console.log('接收方离开：', code, '剩余人数:', sess.receivers.length);
        // 通知发送方接收方离开
        const senderSocket = io.sockets.sockets.get(sess.sender);
        if (senderSocket) {
          senderSocket.emit('receiver:left', { count: sess.receivers.length, receiverId: socket.id });
        }
      }
    }
  });

  socket.on('receiver:join', (code) => {
    const sess = sessions.get(code);
    if (!sess) {
      socket.emit('error', '取件码不存在');
      return;
    }
    // 允许多个接收方加入
    if (!sess.receivers.includes(socket.id)) {
      sess.receivers.push(socket.id);
      // 为新接收方初始化独立的信令状态
      sess.receiverSignals[socket.id] = {
        offer: null,
        candidates: []
      };
    }
    socket.emit('receiver:joined', {
      name: sess.fileInfo.name,
      size: sess.fileInfo.size,
      receiverCount: sess.receivers.length
    });
    // 通知发送方有新接收方加入，发送方会为新接收方创建新的 PeerConnection
    const senderSocket = io.sockets.sockets.get(sess.sender);
    if (senderSocket) {
      senderSocket.emit('receiver:new', { receiverId: socket.id, count: sess.receivers.length });
    }
    // 发送该接收方独有的 offer 和 candidates
    const receiverSig = sess.receiverSignals[socket.id];
    if (receiverSig && receiverSig.offer) {
      socket.emit('signal', { code, type: 'offer', data: receiverSig.offer });
    }
    if (receiverSig && receiverSig.candidates) {
      receiverSig.candidates.forEach(c => socket.emit('signal', { code, type: 'candidate', data: c }));
    }
  });

  socket.on('signal', ({ code, type, data, targetId }) => {
      const sess = sessions.get(code);
      if (!sess) return;

      if (type === 'offer') {
        // 只发送给指定的接收方
        if (targetId && sess.receiverSignals[targetId]) {
          sess.receiverSignals[targetId].offer = data;
          const receiverSocket = io.sockets.sockets.get(targetId);
          if (receiverSocket) {
            receiverSocket.emit('signal', { code, type: 'offer', data });
          }
        }
      } else if (type === 'answer') {
        const senderSocket = io.sockets.sockets.get(sess.sender);
        if (senderSocket) senderSocket.emit('signal', { code, type: 'answer', data, targetId });
      } else if (type === 'candidate') {
        if (socket.id === sess.sender) {
          // 只发送给指定的接收方
          if (targetId && sess.receiverSignals[targetId]) {
            sess.receiverSignals[targetId].candidates.push(data);
            const receiverSocket = io.sockets.sockets.get(targetId);
            if (receiverSocket) {
              receiverSocket.emit('signal', { code, type: 'candidate', data });
            }
          }
        } else if (sess.receivers.includes(socket.id)) {
          const senderSocket = io.sockets.sockets.get(sess.sender);
          if (senderSocket) senderSocket.emit('signal', { code, type: 'candidate', data, targetId: socket.id });
        }
      }
    });

  socket.on('disconnect', () => {
    for (const [code, sess] of sessions) {
      if (sess.sender === socket.id) {
        // 发送端断开，通知所有接收方
        sess.receivers.forEach(receiverId => {
          const receiverSocket = io.sockets.sockets.get(receiverId);
          if (receiverSocket) {
            receiverSocket.emit('sender:disconnected');
          }
        });
        sessions.delete(code);
        console.log('会话清除（发送方断开）：', code);
        break;
      } else if (sess.receivers.includes(socket.id)) {
        // 接收方断开，从列表中移除
        sess.receivers = sess.receivers.filter(id => id !== socket.id);
        // 清理该接收方的信令状态
        delete sess.receiverSignals[socket.id];
        console.log('接收方断开，剩余接收方：', sess.receivers.length);
        // 通知发送方
        const senderSocket = io.sockets.sockets.get(sess.sender);
        if (senderSocket) {
          senderSocket.emit('receiver:left', { count: sess.receivers.length, receiverId: socket.id });
        }
        break;
      }
    }
    console.log('客户端断开：', socket.id);
  });
});

server.listen(3001, '127.0.0.1', () => {
  console.log('信令服务已启动：127.0.0.1:3001');
});