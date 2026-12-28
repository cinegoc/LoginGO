const express = require('express');
const mongoose = require('mongoose');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const cors = require('cors');
const multer = require('multer');
const http = require('http');
const { Server } = require('socket.io');

const {
    S3Client,
    PutObjectCommand,
    DeleteObjectCommand
} = require('@aws-sdk/client-s3');

const cloudinary = require('cloudinary').v2;
const streamifier = require('streamifier');

require('dotenv').config();

// ================= CONFIGURAÇÕES E VARIÁVEIS DE AMBIENTE =================
const PORT = process.env.PORT || 3000;
const MONGO_URL = process.env.MONGO_URL || process.env.MONGODB_URI;
const JWT_SECRET = process.env.JWT_SECRET || "CHAVE_SECRETA_CINEGO_2026";
const API_KEY_SECRET = process.env.APP_API_KEY || "SUA_CHAVE_MESTRA_STREAMING_2026";
const STORAGE = process.env.STORAGE || "r2";

// Senha Mestre (T9 em letras) — configure MASTER_PIN_T9 no Render
// Mapa: 0=X, 1=Q, 2=A, 3=D, 4=G, 5=J, 6=M, 7=P, 8=T, 9=W
// Ex: "XQQX" corresponde ao PIN numérico "0110" | "AJTX" corresponde a "2580"
const MASTER_PIN_T9 = (process.env.MASTER_PIN_T9 || "XQQX").trim().toUpperCase();

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
    cors: { origin: "*" }
});

app.use(cors());
app.use(express.json({ limit: '10mb' }));

// Rota de Health Check
app.get('/', (req, res) => {
    return res.status(200).json({ status: 'online', message: 'Servidor Unificado Prime Studio em execução' });
});

// Mapas de controle de conexões Socket para usuários e agentes
const userActiveSockets = new Map();
const agentActiveSockets = new Map();

function countActiveConnections(map) {
    let count = 0;
    for (const set of map.values()) {
        if (set && set.size > 0) count++;
    }
    return count;
}

// Helper: enriquece um reporte (ou lista) com os dados públicos do usuário
async function enrichReportsWithUsers(reports) {
    const isArray = Array.isArray(reports);
    const list = isArray ? reports : [reports];

    const userIds = [...new Set(
        list
            .map(r => (r && r.userId ? String(r.userId).trim() : ''))
            .filter(id => mongoose.Types.ObjectId.isValid(id))
    )];

    const users = userIds.length > 0
        ? await User.find({ _id: { $in: userIds } })
            .select('name avatar email plan studio isOnline lastSeen')
            .lean()
        : [];

    const userMap = new Map(users.map(u => [String(u._id), u]));

    const enriched = list.map(r => {
        const obj = r && typeof r.toObject === 'function' ? r.toObject() : { ...r };
        const u = obj.userId ? userMap.get(String(obj.userId).trim()) : null;
        obj.status = obj.status === 'resolved' ? 'resolved' : 'pending';
        obj.user = u ? {
            id: String(u._id),
            name: u.name || 'Usuário',
            avatar: u.avatar || '',
            email: u.email || '',
            plan: u.plan || 'FREE',
            studio: Boolean(u.studio),
            isOnline: Boolean(u.isOnline),
            lastSeen: u.lastSeen || null
        } : null;
        return obj;
    });

    return isArray ? enriched : enriched[0];
}

// Helper: emite contadores de notificação (bolinha vermelha / sininho) em tempo real para Admin e/ou Usuário
async function emitNotificationsUpdate(ioInstance, targetUserId = null) {
    try {
        const [adminUnreadMessages, pendingReports] = await Promise.all([
            SupportMessage.countDocuments({ senderModel: 'user', status: { $ne: 'read' } }),
            Report.countDocuments({ $or: [{ status: 'pending' }, { status: { $exists: false } }] })
        ]);

        ioInstance.to('admin_support_room').emit('notifications_updated', {
            scope: 'admin',
            unreadMessages: adminUnreadMessages,
            pendingReports,
            unreadNotifications: 0,
            totalBadge: adminUnreadMessages + pendingReports,
            updatedAt: new Date().toISOString()
        });

        if (targetUserId && mongoose.Types.ObjectId.isValid(targetUserId)) {
            const uIdStr = String(targetUserId);
            const [userUnreadMessages, userUnreadNotifications] = await Promise.all([
                SupportMessage.countDocuments({
                    userId: uIdStr,
                    senderModel: 'admin',
                    status: { $ne: 'read' }
                }),
                UserNotification.countDocuments({
                    userId: uIdStr,
                    read: false
                })
            ]);

            ioInstance.to(`user_${uIdStr}`).emit('notifications_updated', {
                scope: 'user',
                userId: uIdStr,
                unreadMessages: userUnreadMessages,
                unreadNotifications: userUnreadNotifications,
                pendingReports: 0,
                totalBadge: userUnreadMessages + userUnreadNotifications,
                updatedAt: new Date().toISOString()
            });
        }
    } catch (e) {
        console.error('[Socket] Erro ao emitir notifications_updated:', e);
    }
}

async function emitOnlineStats(ioInstance) {
    try {
        const onlineUsers = countActiveConnections(userActiveSockets);
        const onlineAdmins = countActiveConnections(agentActiveSockets);
        const totalOnline = onlineUsers + onlineAdmins;

        const now = new Date();
        const sevenDaysAgo = new Date(now.getTime() - 7 * 24 * 60 * 60 * 1000);

        const [
            totalUsers,
            vipUsers,
            newUsers7d,
            totalPlaylists,
            totalReports,
            totalLikes,
            totalDislikes
        ] = await Promise.all([
            User.countDocuments({}),
            User.countDocuments({ plan: 'VIP' }),
            User.countDocuments({ createdAt: { $gte: sevenDaysAgo } }),
            Playlist.countDocuments({}),
            Report.countDocuments({ $or: [{ status: 'pending' }, { status: { $exists: false } }] }),
            Interaction.countDocuments({ type: 'LIKE' }),
            Interaction.countDocuments({ type: 'DISLIKE' })
        ]);

        const payload = {
            onlineUsers,
            onlineAdmins,
            totalOnline,
            totalUsers,
            vipUsers,
            newUsers7d,
            totalPlaylists,
            totalReports,
            totalLikes,
            totalDislikes,
            serverTime: now.toISOString()
        };

        ioInstance.to('admin_support_room').emit('online_stats_updated', payload);
        ioInstance.emit('online_stats_updated', payload);
    } catch (e) {
        console.error('[Socket] Erro ao emitir online_stats_updated:', e);
    }
}

async function setOfflineUser(userId, ioInstance, isAgent = false) {
    if (!userId || !mongoose.Types.ObjectId.isValid(userId)) return;
    const uIdStr = userId.toString();

    if (isAgent) {
        agentActiveSockets.delete(uIdStr);
    } else {
        userActiveSockets.delete(uIdStr);
    }

    const lastSeen = new Date();
    try {
        const user = await User.findById(uIdStr);
        if (!user) return;

        if (user.studio) {
            const totalAgentSockets = Array.from(agentActiveSockets.values()).reduce((acc, set) => acc + set.size, 0);
            if (totalAgentSockets > 0) return;
        }

        await User.findByIdAndUpdate(uIdStr, { isOnline: false, lastSeen });
        const formattedLastSeen = lastSeen.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });

        if (user.studio) {
            ioInstance.emit('support_status', {
                userId: uIdStr,
                isOnline: false,
                lastSeen: formattedLastSeen,
                agentName: "",
                agentAvatar: ""
            });
        } else {
            ioInstance.to('admin_support_room').emit('user_status_changed', { userId: uIdStr, isOnline: false, lastSeen: formattedLastSeen });
            ioInstance.to(uIdStr).emit('user_status_changed', { userId: uIdStr, isOnline: false, lastSeen: formattedLastSeen });
        }

        await emitOnlineStats(ioInstance);
    } catch (e) {
        console.error('[Socket] Erro crítico ao persistir status offline:', e);
    }
}

// ================= TEMPO REAL (SOCKET.IO) =================
io.on('connection', (socket) => {

    socket.on('join_user_room', async (userId) => {
        if (userId && mongoose.Types.ObjectId.isValid(userId)) {
            const uIdStr = userId.toString();
            socket.join(`user_${uIdStr}`);
            socket.join(uIdStr);

            if (!userActiveSockets.has(uIdStr)) {
                userActiveSockets.set(uIdStr, new Set());
            }
            userActiveSockets.get(uIdStr).add(socket.id);

            try {
                const user = await User.findById(uIdStr);
                if (user && !user.studio) {
                    await User.findByIdAndUpdate(uIdStr, { isOnline: true });
                    io.to('admin_support_room').emit('user_status_changed', { userId: uIdStr, isOnline: true, lastSeen: "" });
                    io.to(`user_${uIdStr}`).emit('user_status_changed', { userId: uIdStr, isOnline: true, lastSeen: "" });
                }
                await emitOnlineStats(io);
                await emitNotificationsUpdate(io, uIdStr);
            } catch (e) {
                console.error('[Socket] Erro ao atualizar status online do usuário:', e);
            }
        }
    });

    socket.on('join_admin_support', async (adminId) => {
        const targetId = adminId || (socket.handshake.auth && socket.handshake.auth.userId);
        socket.join('admin_support_room');

        if (targetId && mongoose.Types.ObjectId.isValid(targetId)) {
            const uIdStr = targetId.toString();
            socket.join(`user_${uIdStr}`);
            socket.join(uIdStr);

            if (!agentActiveSockets.has(uIdStr)) {
                agentActiveSockets.set(uIdStr, new Set());
            }
            agentActiveSockets.get(uIdStr).add(socket.id);

            try {
                const adminUser = await User.findById(uIdStr);
                if (adminUser && adminUser.studio) {
                    await User.findByIdAndUpdate(uIdStr, { isOnline: true });
                    io.emit('support_status', {
                        userId: uIdStr,
                        isOnline: true,
                        lastSeen: "",
                        agentName: adminUser.name,
                        agentAvatar: adminUser.avatar
                    });
                }
                await emitOnlineStats(io);
                await emitNotificationsUpdate(io);
            } catch (e) {
                console.error('[Socket] Erro ao atualizar status online do admin:', e);
            }
        } else {
            await emitOnlineStats(io);
            await emitNotificationsUpdate(io);
        }
    });

    socket.on('request_online_stats', async () => {
        await emitOnlineStats(io);
    });

    socket.on('request_notifications', async (userId) => {
        await emitNotificationsUpdate(io, userId || null);
    });

    socket.on('support_status', (data) => {
        if (data) {
            io.emit('support_status', data);
        }
    });

    socket.on('user_typing', (data) => {
        if (data && data.userId) {
            const payload = {
                userId: data.userId.toString(),
                isTyping: Boolean(data.isTyping)
            };
            io.to('admin_support_room').emit('user_typing', payload);
            io.to('admin_support_room').emit('typing_status', payload);
        }
    });

    socket.on('support_typing', (data) => {
        if (data && data.userId) {
            io.to(`user_${data.userId}`).emit('support_typing', {
                userId: data.userId.toString(),
                isTyping: Boolean(data.isTyping),
                name: data.name || "Suporte Cine GO!"
            });
        }
    });

    socket.on('mark_as_read', async (userId) => {
        const uId = typeof userId === 'string' ? userId : (userId && userId.userId ? userId.userId : null);
        if (!uId || !mongoose.Types.ObjectId.isValid(uId)) return;

        try {
            const now = new Date();
            await SupportMessage.updateMany(
                { userId: uId, status: { $ne: 'read' } },
                { $set: { status: 'read', readAt: now } }
            );

            io.to(`user_${uId}`).emit('messages_read', { userId: uId, status: 'read', readAt: now });
            io.to('admin_support_room').emit('messages_read', { userId: uId, status: 'read', readAt: now });
            await emitNotificationsUpdate(io, uId);
        } catch (err) {
            console.error('[Socket] Erro ao marcar como lido via Socket:', err);
        }
    });

    socket.on('get_support_status', async (userId) => {
        try {
            let activeAgent = null;
            for (let [agId, socketSet] of agentActiveSockets.entries()) {
                if (socketSet.size > 0) {
                    const agUser = await User.findById(agId);
                    if (agUser && agUser.studio) {
                        activeAgent = agUser;
                        break;
                    }
                }
            }

            if (activeAgent) {
                socket.emit('support_status', {
                    isOnline: true,
                    lastSeen: "",
                    agentName: activeAgent.name,
                    agentAvatar: activeAgent.avatar
                });
            } else {
                socket.emit('support_status', {
                    isOnline: false,
                    lastSeen: "Offline",
                    agentName: "Suporte Cine GO!",
                    agentAvatar: ""
                });
            }
        } catch (e) {
            console.error('[Socket] Erro ao buscar status do suporte:', e);
        }
    });

    socket.on('send_report', async (data) => {
        const { itemId, title, reason, userId } = data || {};
        try {
            if (itemId || reason) {
                const newReport = await Report.create({
                    itemId,
                    title,
                    reason,
                    userId,
                    status: 'pending'
                });
                const enriched = await enrichReportsWithUsers(newReport);
                io.to('admin_support_room').emit('new_report', enriched);
                io.to('admin_support_room').emit('ranking_updated', { reason: 'report', itemId: itemId || '' });
                await emitOnlineStats(io);
                await emitNotificationsUpdate(io);
            }
        } catch (err) {
            console.error('[Socket] Erro ao salvar reporte no banco:', err);
        }
    });

    socket.on('disconnect', async () => {
        for (let [userId, socketSet] of userActiveSockets.entries()) {
            if (socketSet.has(socket.id)) {
                socketSet.delete(socket.id);
                if (socketSet.size === 0) {
                    await setOfflineUser(userId, io, false);
                } else {
                    await emitOnlineStats(io);
                }
                break;
            }
        }
        for (let [adminId, socketSet] of agentActiveSockets.entries()) {
            if (socketSet.has(socket.id)) {
                socketSet.delete(socket.id);
                await setOfflineUser(adminId, io, true);
                break;
            }
        }
    });
});

// Middleware de verificação de API KEY
function verifyApiKey(req, res, next) {
    const clientApiKey = req.headers['x-api-key'];
    if (!clientApiKey || clientApiKey !== API_KEY_SECRET) {
        return res.status(403).json({ error: 'Acesso negado: Chave de API inválida ou ausente.' });
    }
    next();
}

app.use(verifyApiKey);

// ================= SCHEMAS E MODELOS MONGOOSE =================
const UserSchema = new mongoose.Schema({
    email: { type: String, unique: true },
    password: String,
    name: String,
    avatar: String,
    plan: { type: String, default: 'FREE' },
    studio: { type: Boolean, default: false },
    purchaseToken: { type: String, default: null },
    recoveryCode: { type: String, unique: true },
    profile: { type: mongoose.Schema.Types.Mixed, default: {} },
    isOnline: { type: Boolean, default: false },
    lastSeen: { type: Date, default: Date.now },
    createdAt: { type: Date, default: Date.now }
});

const User = mongoose.model('User', UserSchema);

const SupportMessageSchema = new mongoose.Schema({
    userId: { type: mongoose.Schema.Types.ObjectId, ref: 'User', required: true },
    senderId: { type: mongoose.Schema.Types.ObjectId, ref: 'User', required: true },
    senderModel: { type: String, enum: ['user', 'admin'], required: true },
    message: { type: String, required: true },
    status: { type: String, enum: ['sent', 'delivered', 'read'], default: 'sent' },
    readAt: { type: Date, default: null },
    createdAt: { type: Date, default: Date.now }
});

const SupportMessage = mongoose.model('SupportMessage', SupportMessageSchema);

const ReportSchema = new mongoose.Schema({
    itemId: String,
    title: String,
    reason: String,
    userId: String,
    status: { type: String, enum: ['pending', 'resolved'], default: 'pending' },
    resolvedBy: { type: mongoose.Schema.Types.ObjectId, ref: 'User', default: null },
    resolvedAt: { type: Date, default: null },
    createdAt: { type: Date, default: Date.now }
});

// Limpeza automática via MongoDB TTL: remove SOMENTE reportes concluídos após 14 dias (2 semanas)
ReportSchema.index(
    { resolvedAt: 1 },
    {
        expireAfterSeconds: 14 * 24 * 60 * 60,
        partialFilterExpression: { status: 'resolved' }
    }
);

const Report = mongoose.model('Report', ReportSchema);

// Notificações persistentes para o app do usuário (ex: reporte concluído pelo ADM)
const UserNotificationSchema = new mongoose.Schema({
    userId: { type: String, required: true, index: true },
    type: { type: String, default: 'report_resolved' },
    reportId: { type: String, default: '' },
    itemId: { type: String, default: '' },
    itemTitle: { type: String, default: '' },
    reason: { type: String, default: '' },
    message: { type: String, required: true },
    adminId: { type: String, default: '' },
    adminName: { type: String, default: 'Equipe Prime Studio' },
    adminAvatar: { type: String, default: '' },
    read: { type: Boolean, default: false },
    createdAt: { type: Date, default: Date.now }
});

// Remove notificações do usuário automaticamente após 30 dias
UserNotificationSchema.index({ createdAt: 1 }, { expireAfterSeconds: 30 * 24 * 60 * 60 });

const UserNotification = mongoose.model('UserNotification', UserNotificationSchema);

// Conexão com o Banco de Dados
if (!MONGO_URL) {
    console.error('❌ [ERRO BANCO] MONGO_URL não foi informada no arquivo .env');
} else {
    mongoose.connect(MONGO_URL)
        .then(() => console.log('✅ MongoDB conectado com sucesso'))
        .catch(err => console.error('❌ Erro ao conectar no MongoDB:', err.message));
}

function generateRecoveryCode() {
    const a = Math.floor(1000 + Math.random() * 9000);
    const b = Math.floor(1000 + Math.random() * 9000);
    return `SG-${a}-${b}`;
}

async function createUniqueRecoveryCode() {
    let code;
    do {
        code = generateRecoveryCode();
    } while (await User.findOne({ recoveryCode: code }));
    return code;
}

// Middleware de Autenticação JWT
function auth(req, res, next) {
    const token = req.headers.authorization?.replace('Bearer ', '');
    if (!token) return res.status(401).json({ error: 'Token de sessão ausente' });

    try {
        const decoded = jwt.verify(token, JWT_SECRET);
        req.userId = decoded.id;
        next();
    } catch (err) {
        return res.status(401).json({ error: 'Token de sessão inválido ou expirado' });
    }
}

// Configuração do Multer e Storage R2 / Cloudinary
const r2 = new S3Client({
    region: 'auto',
    endpoint: `https://${process.env.R2_ACCOUNT_ID}.r2.cloudflarestorage.com`,
    credentials: {
        accessKeyId: process.env.R2_ACCESS_KEY_ID,
        secretAccessKey: process.env.R2_SECRET_ACCESS_KEY
    }
});

cloudinary.config({
    cloud_name: process.env.CLOUDINARY_CLOUD_NAME,
    api_key: process.env.CLOUDINARY_API_KEY,
    api_secret: process.env.CLOUDINARY_API_SECRET
});

const upload = multer({ storage: multer.memoryStorage() });

async function handleImageUpload(file, folder = "avatars") {
    if (STORAGE === "r2") {
        const ext = file.originalname.split('.').pop() || 'jpg';
        const fileName = `${folder}/${Date.now()}-${Math.random().toString(36).substring(2)}.${ext}`;

        await r2.send(
            new PutObjectCommand({
                Bucket: process.env.R2_BUCKET,
                Key: fileName,
                Body: file.buffer,
                ContentType: file.mimetype,
                CacheControl: 'public, max-age=31536000'
            })
        );
        return `${process.env.R2_PUBLIC_URL}/${fileName}`;
    }

    if (STORAGE === "cloudinary") {
        const result = await new Promise((resolve, reject) => {
            const stream = cloudinary.uploader.upload_stream(
                { folder: folder },
                (error, result) => {
                    if (error) reject(error);
                    else resolve(result);
                }
            );
            streamifier.createReadStream(file.buffer).pipe(stream);
        });
        return result.secure_url;
    }

    throw new Error("Storage não configurado corretamente");
}

async function deleteImageFromStorage(imageUrl) {
    if (!imageUrl || typeof imageUrl !== 'string') return;
    try {
        if (STORAGE === "r2" && process.env.R2_PUBLIC_URL) {
            if (imageUrl.startsWith(process.env.R2_PUBLIC_URL)) {
                const key = imageUrl.replace(process.env.R2_PUBLIC_URL + "/", "");
                if (key) {
                    await r2.send(new DeleteObjectCommand({
                        Bucket: process.env.R2_BUCKET,
                        Key: key
                    }));
                }
            }
        } else if (STORAGE === "cloudinary") {
            const parts = imageUrl.split('/');
            const publicId = parts.slice(-2).join('/').split('.')[0];
            if (publicId) {
                await cloudinary.uploader.destroy(publicId);
            }
        }
    } catch (e) {
        console.error("[Storage] Erro ao deletar imagem antiga:", e);
    }
}

app.post('/upload-avatar', upload.single('file'), async (req, res) => {
    try {
        if (!req.file) return res.status(400).json({ error: 'Arquivo não enviado' });
        const url = await handleImageUpload(req.file, "avatars");
        return res.json({ success: true, url });
    } catch (err) {
        console.error("UPLOAD ERROR:", err);
        return res.status(500).json({ error: "Erro no upload" });
    }
});

// ================= AUTENTICAÇÃO E CONTA DE USUÁRIO =================
app.post('/register', async (req, res) => {
    const { email, password, name, avatar, plan = 'FREE', profile = {} } = req.body;
    if (!email || !password || !name) return res.status(400).json({ error: 'Preencha todos os campos' });

    try {
        const cleanEmail = email.trim().toLowerCase();
        const exists = await User.findOne({ email: cleanEmail });
        if (exists) return res.status(400).json({ error: 'Email já cadastrado' });

        const hash = await bcrypt.hash(password, 10);
        const recoveryCode = await createUniqueRecoveryCode();

        const user = await User.create({
            email: cleanEmail,
            password: hash,
            name,
            avatar,
            plan,
            studio: false,
            recoveryCode,
            profile
        });

        await emitOnlineStats(io);

        return res.json({
            success: true,
            recoveryCode,
            user: {
                id: user._id,
                name: user.name,
                email: user.email,
                avatar: user.avatar,
                plan: user.plan,
                studio: user.studio,
                recoveryCode: user.recoveryCode,
                profile: user.profile,
                isOnline: user.isOnline,
                lastSeen: user.lastSeen
            }
        });
    } catch (err) {
        console.error("ERRO NO CADASTRO:", err);
        return res.status(500).json({ error: 'Erro interno no cadastro' });
    }
});

app.post('/login', async (req, res) => {
    const { email, password } = req.body;
    if (!email || !password) {
        return res.status(400).json({ error: 'Preencha e-mail e senha' });
    }

    try {
        const cleanEmail = email.trim().toLowerCase();
        const user = await User.findOne({ email: cleanEmail });
        if (!user) return res.status(400).json({ error: 'Usuário não encontrado' });

        if (!user.password) {
            return res.status(400).json({ error: 'Usuário sem senha cadastrada no banco' });
        }

        const ok = await bcrypt.compare(password, user.password);
        if (!ok) return res.status(401).json({ error: 'Senha inválida' });

        const token = jwt.sign({ id: user._id }, JWT_SECRET, { expiresIn: '30d' });

        return res.json({
            token,
            user: {
                id: user._id,
                name: user.name,
                email: user.email,
                avatar: user.avatar,
                plan: user.plan || 'FREE',
                studio: user.studio !== undefined ? user.studio : false,
                recoveryCode: user.recoveryCode,
                profile: user.profile || {},
                isOnline: user.isOnline,
                lastSeen: user.lastSeen
            }
        });
    } catch (err) {
        console.error("ERRO NO LOGIN:", err);
        return res.status(500).json({ error: 'Erro interno no servidor', details: err.message });
    }
});

app.get('/user/:id', async (req, res) => {
    try {
        const user = await User.findById(req.params.id).select('name avatar plan studio');
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        return res.json({
            success: true,
            id: user._id,
            name: user.name,
            avatar: user.avatar,
            plan: user.plan,
            studio: user.studio
        });
    } catch (err) {
        console.error("ERRO AO BUSCAR CRIADOR:", err);
        return res.status(500).json({ error: 'Erro interno ao buscar criador' });
    }
});

app.get('/api/user/creator/:id', async (req, res) => {
    try {
        const creator = await User.findById(req.params.id).select('name avatar plan studio');
        if (!creator) return res.status(404).json({ error: 'Criador não encontrado' });

        return res.json({
            success: true,
            creator: {
                name: creator.name,
                avatar: creator.avatar,
                plan: creator.plan,
                studio: creator.studio
            }
        });
    } catch (err) {
        console.error("ERRO AO BUSCAR CRIADOR API:", err);
        return res.status(500).json({ error: 'Erro interno ao buscar criador' });
    }
});

app.get('/me', auth, async (req, res) => {
    try {
        const user = await User.findById(req.userId).select('-password');
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        return res.json({
            user: {
                id: user._id,
                name: user.name,
                email: user.email,
                avatar: user.avatar,
                plan: user.plan || 'FREE',
                studio: user.studio !== undefined ? user.studio : false,
                recoveryCode: user.recoveryCode,
                profile: user.profile || {},
                isOnline: user.isOnline,
                lastSeen: user.lastSeen
            }
        });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro interno' });
    }
});

// ================= ROTAS DE PERFIL COMPATÍVEIS COM O APP ANDROID =================

app.get('/api/user/profile', auth, async (req, res) => {
    try {
        const user = await User.findById(req.userId).select('-password');
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        return res.json({
            success: true,
            user: {
                id: user._id,
                name: user.name,
                email: user.email,
                avatar: user.avatar,
                plan: user.plan || 'FREE',
                studio: user.studio !== undefined ? user.studio : false,
                recoveryCode: user.recoveryCode,
                profile: user.profile || {},
                isOnline: user.isOnline,
                lastSeen: user.lastSeen
            }
        });
    } catch (err) {
        console.error("ERRO GET PERFIL:", err);
        return res.status(500).json({ error: 'Erro interno ao buscar perfil' });
    }
});

app.put('/profile', auth, async (req, res) => {
    const { name, avatar, profile = {} } = req.body;
    try {
        const user = await User.findById(req.userId);
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        if (typeof name === 'string' && name.trim()) user.name = name.trim();
        if (typeof avatar === 'string' && avatar.trim()) {
            if (user.avatar && user.avatar !== avatar) {
                await deleteImageFromStorage(user.avatar);
            }
            user.avatar = avatar;
        }

        user.profile = { ...user.profile, ...profile };
        await user.save();

        const uIdStr = user._id.toString();
        io.to(`user_${uIdStr}`).emit('user_updated', {
            id: user._id,
            name: user.name,
            email: user.email,
            avatar: user.avatar,
            plan: user.plan || 'FREE',
            studio: user.studio !== undefined ? user.studio : false,
            recoveryCode: user.recoveryCode,
            profile: user.profile,
            isOnline: user.isOnline,
            lastSeen: user.lastSeen
        });

        return res.json({
            success: true,
            user: {
                id: user._id,
                name: user.name,
                email: user.email,
                avatar: user.avatar,
                plan: user.plan || 'FREE',
                studio: user.studio !== undefined ? user.studio : false,
                recoveryCode: user.recoveryCode,
                profile: user.profile,
                isOnline: user.isOnline,
                lastSeen: user.lastSeen
            }
        });
    } catch (err) {
        console.error("ERRO AO ATUALIZAR PERFIL:", err);
        return res.status(500).json({ error: 'Erro interno ao salvar perfil' });
    }
});

app.put('/api/user/profile', auth, upload.single('avatar'), async (req, res) => {
    try {
        const { name, bio, profile } = req.body;
        const user = await User.findById(req.userId);
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        if (typeof name === 'string' && name.trim()) {
            user.name = name.trim();
        }

        let userBio = bio || "";
        if (profile) {
            try {
                const parsed = typeof profile === 'string' ? JSON.parse(profile) : profile;
                if (parsed.bio) userBio = parsed.bio;
            } catch (e) {
                userBio = profile;
            }
        }

        user.profile = { ...(user.profile || {}), bio: userBio };

        if (req.file) {
            if (user.avatar) {
                await deleteImageFromStorage(user.avatar);
            }
            user.avatar = await handleImageUpload(req.file, "avatars");
        }

        await user.save();

        const uIdStr = user._id.toString();
        io.to(`user_${uIdStr}`).emit('user_updated', {
            id: user._id,
            name: user.name,
            email: user.email,
            avatar: user.avatar,
            plan: user.plan || 'FREE',
            studio: user.studio !== undefined ? user.studio : false,
            recoveryCode: user.recoveryCode,
            profile: user.profile,
            isOnline: user.isOnline,
            lastSeen: user.lastSeen
        });

        return res.json({
            success: true,
            message: 'Perfil atualizado com sucesso!',
            user: {
                id: user._id,
                name: user.name,
                email: user.email,
                avatar: user.avatar,
                plan: user.plan || 'FREE',
                studio: user.studio !== undefined ? user.studio : false,
                recoveryCode: user.recoveryCode,
                profile: user.profile,
                isOnline: user.isOnline,
                lastSeen: user.lastSeen
            }
        });
    } catch (err) {
        console.error("ERRO AO SALVAR PERFIL COMPLETO:", err);
        return res.status(500).json({ error: 'Erro interno ao salvar perfil' });
    }
});

app.get('/user/presence/:userId', auth, async (req, res) => {
    try {
        const user = await User.findById(req.params.userId).select('isOnline lastSeen name avatar');
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        return res.json({
            success: true,
            presence: {
                isOnline: user.isOnline || false,
                lastSeen: user.lastSeen || null
            }
        });
    } catch (err) {
        return res.status(500).json({ error: 'Erro ao buscar presença' });
    }
});

app.post('/verify-purchase', auth, async (req, res) => {
    const { purchaseToken } = req.body;
    if (!purchaseToken) return res.status(400).json({ error: 'Token de compra não enviado' });

    try {
        const user = await User.findByIdAndUpdate(
            req.userId,
            { plan: 'VIP', purchaseToken: purchaseToken },
            { new: true }
        );

        if (user) {
            const uIdStr = user._id.toString();
            io.to(`user_${uIdStr}`).emit('user_updated', {
                id: user._id,
                name: user.name,
                email: user.email,
                avatar: user.avatar,
                plan: user.plan,
                studio: user.studio,
                recoveryCode: user.recoveryCode,
                profile: user.profile,
                isOnline: user.isOnline,
                lastSeen: user.lastSeen
            });
            await emitOnlineStats(io);
        }

        return res.json({
            success: true,
            message: 'Plano atualizado para VIP com sucesso!',
            plan: user.plan
        });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro ao processar compra' });
    }
});

app.post('/verify-password', auth, async (req, res) => {
    const { currentPassword } = req.body;
    if (!currentPassword) return res.status(400).json({ error: 'Senha não informada' });

    try {
        const user = await User.findById(req.userId);
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        const valid = await bcrypt.compare(currentPassword, user.password);
        return res.json({ valid });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro interno' });
    }
});

app.put('/change-password', auth, async (req, res) => {
    const { currentPassword, newPassword } = req.body;
    if (!currentPassword || !newPassword) return res.status(400).json({ error: 'Preencha todos os campos' });

    try {
        const user = await User.findById(req.userId);
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        const ok = await bcrypt.compare(currentPassword, user.password);
        if (!ok) return res.status(401).json({ error: 'Senha atual incorreta' });

        user.password = await bcrypt.hash(newPassword, 10);
        await user.save();

        return res.json({ success: true, message: 'Senha alterada com sucesso' });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro interno' });
    }
});

app.put('/change-email', auth, async (req, res) => {
    const { currentPassword, newEmail } = req.body;
    if (!currentPassword || !newEmail) return res.status(400).json({ error: 'Preencha todos os campos' });

    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(newEmail)) {
        return res.status(400).json({ error: 'E-mail inválido' });
    }

    try {
        const user = await User.findById(req.userId);
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        const ok = await bcrypt.compare(currentPassword, user.password);
        if (!ok) return res.status(401).json({ error: 'Senha atual incorreta' });

        const cleanEmail = newEmail.trim().toLowerCase();
        const exists = await User.findOne({ email: cleanEmail });
        if (exists && exists._id.toString() !== user._id.toString()) {
            return res.status(400).json({ error: 'Este e-mail já está em uso' });
        }

        user.email = cleanEmail;
        await user.save();

        const uIdStr = user._id.toString();
        io.to(`user_${uIdStr}`).emit('user_updated', {
            id: user._id,
            name: user.name,
            email: user.email,
            avatar: user.avatar,
            plan: user.plan || 'FREE',
            studio: user.studio,
            recoveryCode: user.recoveryCode,
            profile: user.profile
        });

        return res.json({
            success: true,
            message: 'E-mail alterado com sucesso',
            user: {
                id: user._id,
                name: user.name,
                email: user.email,
                avatar: user.avatar,
                plan: user.plan || 'FREE',
                studio: user.studio,
                recoveryCode: user.recoveryCode,
                profile: user.profile
            }
        });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro interno' });
    }
});

app.post('/recover-with-code', async (req, res) => {
    const { email, recoveryCode, newPassword } = req.body;
    if (!email || !recoveryCode || !newPassword) return res.status(400).json({ error: 'Preencha todos os campos' });

    try {
        const cleanEmail = email.trim().toLowerCase();
        const user = await User.findOne({ email: cleanEmail, recoveryCode });
        if (!user) return res.status(400).json({ error: 'Código inválido' });

        user.password = await bcrypt.hash(newPassword, 10);
        await user.save();

        return res.json({ success: true, message: 'Senha redefinida com sucesso' });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro interno' });
    }
});

// ================= GERENCIAMENTO DO PAINEL ADMIN / STUDIO =================

async function checkAdminPermission(userId) {
    const admin = await User.findById(userId);
    return admin && admin.studio === true;
}

const requireStudioAdmin = async (req, res, next) => {
    try {
        const isAdmin = await checkAdminPermission(req.userId);
        if (!isAdmin) {
            return res.status(403).json({
                error: 'Acesso negado: Apenas usuários com permissão Studio/Admin podem acessar esta rota.'
            });
        }
        next();
    } catch (err) {
        console.error('[STUDIO ADMIN MIDDLEWARE ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao verificar permissão administrativa.' });
    }
};

const handleGetAdminUsers = async (req, res) => {
    try {
        const isAdmin = await checkAdminPermission(req.userId);
        if (!isAdmin) {
            return res.status(403).json({ error: 'Acesso negado: Apenas o estúdio tem acesso ao gerenciamento de usuários.' });
        }

        const users = await User.find().select('-password').sort({ createdAt: -1 });
        return res.json({ success: true, count: users.length, users });
    } catch (err) {
        console.error('[ADMIN LIST ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao listar usuários' });
    }
};

app.get('/api/admin/users', auth, handleGetAdminUsers);
app.get('/admin/users', auth, handleGetAdminUsers);

const handleUpdateAdminUser = async (req, res) => {
    try {
        const isAdmin = await checkAdminPermission(req.userId);
        if (!isAdmin) {
            return res.status(403).json({ error: 'Acesso negado: Apenas administradores podem editar contas.' });
        }

        const updateData = { ...req.body };
        delete updateData.password;

        if (updateData.name && typeof updateData.name === 'string') {
            updateData.name = updateData.name.trim();
        }
        if (updateData.email && typeof updateData.email === 'string') {
            updateData.email = updateData.email.trim().toLowerCase();
        }
        if (updateData.plan && typeof updateData.plan === 'string') {
            updateData.plan = updateData.plan.toUpperCase();
        }
        if (updateData.studio !== undefined) {
            updateData.studio = Boolean(updateData.studio);
        }

        const updatedUser = await User.findByIdAndUpdate(
            req.params.id,
            { $set: updateData },
            { new: true, runValidators: true }
        ).select('-password');

        if (!updatedUser) {
            return res.status(404).json({ error: 'Usuário não encontrado' });
        }

        const uIdStr = updatedUser._id.toString();
        io.to(`user_${uIdStr}`).emit('user_updated', {
            id: updatedUser._id,
            name: updatedUser.name,
            email: updatedUser.email,
            avatar: updatedUser.avatar,
            plan: updatedUser.plan || 'FREE',
            studio: updatedUser.studio !== undefined ? updatedUser.studio : false,
            recoveryCode: updatedUser.recoveryCode,
            profile: updatedUser.profile || {},
            isOnline: updatedUser.isOnline,
            lastSeen: updatedUser.lastSeen
        });

        await emitOnlineStats(io);

        return res.json({
            success: true,
            message: 'Perfil de usuário atualizado no painel com sucesso!',
            user: updatedUser
        });
    } catch (err) {
        console.error('[ADMIN EDIT USER ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao editar usuário via painel admin' });
    }
};

app.put('/api/admin/users/:id', auth, handleUpdateAdminUser);
app.put('/admin/user/:id', auth, handleUpdateAdminUser);

const handleResetUserPassword = async (req, res) => {
    try {
        const isAdmin = await checkAdminPermission(req.userId);
        if (!isAdmin) {
            return res.status(403).json({ error: 'Acesso negado: Apenas administradores podem redefinir senhas.' });
        }

        const { newPassword } = req.body;
        if (!newPassword || newPassword.trim().length < 4) {
            return res.status(400).json({ error: 'Informe uma nova senha válida com no mínimo 4 caracteres.' });
        }

        const user = await User.findById(req.params.id);
        if (!user) {
            return res.status(404).json({ error: 'Usuário não encontrado' });
        }

        user.password = await bcrypt.hash(newPassword.trim(), 10);
        await user.save();

        return res.json({
            success: true,
            message: `Senha do usuário ${user.name || user.email} redefinida com sucesso!`
        });
    } catch (err) {
        console.error('[ADMIN RESET PASSWORD ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao redefinir senha do usuário' });
    }
};

app.put('/api/admin/users/:id/reset-password', auth, handleResetUserPassword);
app.put('/admin/user/:id/reset-password', auth, handleResetUserPassword);

app.put('/admin/change-plan', auth, async (req, res) => {
    const { email, plan } = req.body;
    if (!email || !plan) return res.status(400).json({ error: 'Preencha e-mail e plano' });

    try {
        const isAdmin = await checkAdminPermission(req.userId);
        if (!isAdmin) return res.status(403).json({ error: 'Acesso negado' });

        const cleanEmail = email.trim().toLowerCase();
        const user = await User.findOneAndUpdate(
            { email: cleanEmail },
            { plan: plan.toUpperCase() },
            { new: true }
        ).select('-password');

        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        const uIdStr = user._id.toString();
        io.to(`user_${uIdStr}`).emit('user_updated', {
            id: user._id,
            name: user.name,
            email: user.email,
            avatar: user.avatar,
            plan: user.plan,
            studio: user.studio,
            recoveryCode: user.recoveryCode,
            profile: user.profile,
            isOnline: user.isOnline,
            lastSeen: user.lastSeen
        });

        await emitOnlineStats(io);

        return res.json({
            success: true,
            message: `Plano alterado para ${user.plan}`,
            user
        });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro ao alterar plano' });
    }
});

app.put('/admin/toggle-studio/:id', auth, async (req, res) => {
    try {
        const isAdmin = await checkAdminPermission(req.userId);
        if (!isAdmin) return res.status(403).json({ error: 'Acesso negado' });

        const user = await User.findById(req.params.id);
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        user.studio = !user.studio;
        await user.save();

        const uIdStr = user._id.toString();
        io.to(`user_${uIdStr}`).emit('user_updated', {
            id: user._id,
            name: user.name,
            email: user.email,
            avatar: user.avatar,
            plan: user.plan,
            studio: user.studio,
            recoveryCode: user.recoveryCode,
            profile: user.profile,
            isOnline: user.isOnline,
            lastSeen: user.lastSeen
        });

        await emitOnlineStats(io);

        return res.json({
            success: true,
            message: `Permissão de Studio ${user.studio ? 'ativada' : 'desativada'} com sucesso!`,
            studio: user.studio
        });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro ao alterar permissão de estúdio' });
    }
});

app.delete('/admin/user/:id', auth, async (req, res) => {
    try {
        const isAdmin = await checkAdminPermission(req.userId);
        if (!isAdmin) return res.status(403).json({ error: 'Acesso negado' });

        const deleted = await User.findByIdAndDelete(req.params.id);
        if (!deleted) return res.status(404).json({ error: 'Usuário não encontrado' });

        await emitOnlineStats(io);

        return res.json({ success: true, message: 'Usuário removido com sucesso' });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro ao deletar usuário' });
    }
});

// ================= ROTA DE NOTIFICAÇÕES (BOLINHA VERMELHA / SININHO — ADMIN E USUÁRIO) =================
app.get('/api/notifications/summary', auth, async (req, res) => {
    try {
        const user = await User.findById(req.userId).select('studio').lean();
        if (!user) return res.status(404).json({ error: 'Usuário não encontrado' });

        if (user.studio === true) {
            const [unreadMessages, pendingReports] = await Promise.all([
                SupportMessage.countDocuments({ senderModel: 'user', status: { $ne: 'read' } }),
                Report.countDocuments({ $or: [{ status: 'pending' }, { status: { $exists: false } }] })
            ]);

            return res.status(200).json({
                success: true,
                scope: 'admin',
                unreadMessages,
                pendingReports,
                unreadNotifications: 0,
                totalBadge: unreadMessages + pendingReports
            });
        }

        const [unreadMessages, unreadNotifications] = await Promise.all([
            SupportMessage.countDocuments({
                userId: req.userId,
                senderModel: 'admin',
                status: { $ne: 'read' }
            }),
            UserNotification.countDocuments({
                userId: String(req.userId),
                read: false
            })
        ]);

        return res.status(200).json({
            success: true,
            scope: 'user',
            unreadMessages,
            unreadNotifications,
            pendingReports: 0,
            totalBadge: unreadMessages + unreadNotifications
        });
    } catch (err) {
        console.error('Erro ao buscar resumo de notificações:', err);
        return res.status(500).json({ error: 'Erro interno ao buscar notificações' });
    }
});

// Lista as notificações do usuário comum (ícone de sininho)
app.get('/api/notifications/user', auth, async (req, res) => {
    try {
        const uIdStr = String(req.userId);
        const [notifications, unreadCount] = await Promise.all([
            UserNotification.find({ userId: uIdStr }).sort({ createdAt: -1 }).limit(50).lean(),
            UserNotification.countDocuments({ userId: uIdStr, read: false })
        ]);

        return res.status(200).json({
            success: true,
            unreadCount,
            notifications
        });
    } catch (err) {
        console.error('Erro ao listar notificações do usuário:', err);
        return res.status(500).json({ error: 'Erro interno ao listar notificações' });
    }
});

// Marca uma notificação específica (ou todas) do usuário como lida
app.post('/api/notifications/user/read', auth, async (req, res) => {
    try {
        const uIdStr = String(req.userId);
        const { notificationId } = req.body || {};

        if (notificationId && mongoose.Types.ObjectId.isValid(notificationId)) {
            await UserNotification.updateOne(
                { _id: notificationId, userId: uIdStr },
                { $set: { read: true } }
            );
        } else {
            await UserNotification.updateMany(
                { userId: uIdStr, read: false },
                { $set: { read: true } }
            );
        }

        await emitNotificationsUpdate(io, uIdStr);

        return res.status(200).json({ success: true });
    } catch (err) {
        console.error('Erro ao marcar notificações como lidas:', err);
        return res.status(500).json({ error: 'Erro interno ao atualizar notificações' });
    }
});

// ================= ROTAS DE SUPORTE =================
app.get('/support/messages/:targetUserId?', auth, async (req, res) => {
    try {
        const requestingUser = await User.findById(req.userId);
        if (!requestingUser) return res.status(404).json({ error: 'Usuário não encontrado' });

        let queryUserId = req.userId;
        if (requestingUser.studio && req.params.targetUserId) {
            queryUserId = req.params.targetUserId;
        }

        const messages = await SupportMessage.find({ userId: queryUserId })
            .sort({ createdAt: 1 })
            .populate('senderId', 'name avatar email isOnline lastSeen');

        return res.json({ success: true, messages });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro ao buscar mensagens' });
    }
});

app.get('/support/admin/chats', auth, async (req, res) => {
    try {
        const requestingUser = await User.findById(req.userId);
        if (!requestingUser || !requestingUser.studio) {
            return res.status(403).json({ error: 'Acesso negado. Apenas estúdio autorizado.' });
        }

        const chats = await SupportMessage.aggregate([
            { $sort: { createdAt: -1 } },
            {
                $group: {
                    _id: "$userId",
                    lastMessage: { $first: "$message" },
                    lastMessageDate: { $first: "$createdAt" },
                    lastMessageStatus: { $first: "$status" },
                    lastMessageSenderModel: { $first: "$senderModel" },
                    unreadCount: {
                        $sum: {
                            $cond: [
                                {
                                    $and: [
                                        { $eq: ["$senderModel", "user"] },
                                        { $ne: ["$status", "read"] }
                                    ]
                                },
                                1,
                                0
                            ]
                        }
                    }
                }
            },
            { $sort: { lastMessageDate: -1 } }
        ]);

        const populatedChats = await User.populate(chats, {
            path: '_id',
            select: 'name email avatar plan studio isOnline lastSeen'
        });

        return res.json({ success: true, chats: populatedChats });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro ao listar chats' });
    }
});

app.post('/support/message', auth, async (req, res) => {
    try {
        const { message, targetUserId } = req.body;
        const senderId = req.userId;

        const sender = await User.findById(senderId);
        if (!sender) return res.status(404).json({ error: 'Usuário não encontrado' });

        const isAdmin = sender.studio === true;
        const chatUserId = isAdmin ? targetUserId : senderId;

        const newMessage = await SupportMessage.create({
            userId: chatUserId,
            senderId,
            senderModel: isAdmin ? 'admin' : 'user',
            message,
            status: 'sent',
            createdAt: new Date()
        });

        const populatedMessage = await SupportMessage.findById(newMessage._id)
            .populate('senderId', 'name avatar email isOnline lastSeen');

        io.to(`user_${chatUserId}`).emit('new_support_message', populatedMessage);
        io.to('admin_support_room').emit('new_support_message', populatedMessage);

        await emitNotificationsUpdate(io, chatUserId);

        return res.status(200).json({ success: true, message: populatedMessage });
    } catch (error) {
        console.error(error);
        return res.status(500).json({ error: error.message });
    }
});

app.post('/support/read', auth, async (req, res) => {
    const { targetUserId } = req.body;
    try {
        const requestingUser = await User.findById(req.userId);
        if (!requestingUser) return res.status(404).json({ error: 'Usuário não encontrado' });

        let chatUserId = req.userId;
        if (requestingUser.studio && targetUserId) {
            chatUserId = targetUserId;
        }

        const now = new Date();
        await SupportMessage.updateMany(
            { userId: chatUserId, senderId: { $ne: req.userId }, status: { $ne: 'read' } },
            { $set: { status: 'read', readAt: now } }
        );

        io.to(`user_${chatUserId}`).emit('messages_read', { userId: chatUserId, status: 'read', readAt: now });
        io.to('admin_support_room').emit('messages_read', { userId: chatUserId, status: 'read', readAt: now });
        await emitNotificationsUpdate(io, chatUserId);

        return res.json({ success: true, readAt: now });
    } catch (err) {
        console.error(err);
        return res.status(500).json({ error: 'Erro ao marcar mensagens como lidas' });
    }
});

// ================= ROTAS DE REPORTES (COMPLETO + TTL 14 DIAS + DADOS DO USUÁRIO + NOTIFICAÇÃO AO USUÁRIO) =================

// Listar reportes (opcional: ?status=pending ou ?status=resolved)
app.get('/api/reports', async (req, res) => {
    try {
        const { status } = req.query;
        const filter = {};
        if (status === 'pending') {
            filter.$or = [{ status: 'pending' }, { status: { $exists: false } }];
        } else if (status === 'resolved') {
            filter.status = 'resolved';
        }

        const [reports, pendingCount, resolvedCount] = await Promise.all([
            Report.find(filter).sort({ createdAt: -1 }),
            Report.countDocuments({ $or: [{ status: 'pending' }, { status: { $exists: false } }] }),
            Report.countDocuments({ status: 'resolved' })
        ]);

        const enriched = await enrichReportsWithUsers(reports);

        return res.status(200).json({
            success: true,
            count: enriched.length,
            pendingCount,
            resolvedCount,
            reports: enriched
        });
    } catch (err) {
        console.error('Erro ao listar reportes:', err);
        return res.status(500).json({ error: 'Erro interno ao listar reportes' });
    }
});

// Criar reporte (já enriquece com dados do usuário e notifica em tempo real)
app.post('/api/report', async (req, res) => {
    try {
        const { itemId, title, reason, userId } = req.body;
        const newReport = await Report.create({
            itemId,
            title,
            reason,
            userId,
            status: 'pending'
        });

        const enriched = await enrichReportsWithUsers(newReport);

        io.to('admin_support_room').emit('new_report', enriched);
        io.to('admin_support_room').emit('ranking_updated', { reason: 'report', itemId: itemId || '' });
        await emitOnlineStats(io);
        await emitNotificationsUpdate(io);

        return res.status(200).json({
            success: true,
            message: 'Reporte salvo com sucesso!',
            report: enriched
        });
    } catch (err) {
        console.error('Erro ao processar reporte:', err);
        return res.status(500).json({ error: 'Erro interno ao salvar reporte' });
    }
});

// Concluir ou reabrir um reporte (concluídos notificam o usuário com nome/avatar do ADM e expiram em 14 dias)
app.put('/api/reports/:id/resolve', auth, requireStudioAdmin, async (req, res) => {
    try {
        const { id } = req.params;
        if (!mongoose.Types.ObjectId.isValid(id)) {
            return res.status(400).json({ error: 'ID de reporte inválido' });
        }

        const nextStatus = req.body?.status === 'pending' ? 'pending' : 'resolved';
        const update = nextStatus === 'resolved'
            ? { status: 'resolved', resolvedBy: req.userId, resolvedAt: new Date() }
            : { status: 'pending', resolvedBy: null, resolvedAt: null };

        const updated = await Report.findByIdAndUpdate(id, { $set: update }, { new: true });
        if (!updated) {
            return res.status(404).json({ error: 'Reporte não encontrado' });
        }

        const enriched = await enrichReportsWithUsers(updated);

        // Notifica o usuário que fez o reporte quando o status muda para 'resolved'
        const targetUserId = updated.userId ? String(updated.userId).trim() : '';
        if (nextStatus === 'resolved' && mongoose.Types.ObjectId.isValid(targetUserId)) {
            const adminUser = await User.findById(req.userId).select('name avatar').lean();
            const adminName = (adminUser && adminUser.name) ? adminUser.name : 'Equipe Prime Studio';
            const adminAvatar = (adminUser && adminUser.avatar) ? adminUser.avatar : '';
            const itemTitle = updated.title || 'conteúdo reportado';
            const reasonText = updated.reason || '';

            const message = reasonText
                ? `Obrigado pelo seu reporte! O problema em "${itemTitle}" (${reasonText}) foi resolvido por ${adminName}.`
                : `Obrigado pelo seu reporte! O problema em "${itemTitle}" foi resolvido por ${adminName}.`;

            const notification = await UserNotification.create({
                userId: targetUserId,
                type: 'report_resolved',
                reportId: String(updated._id),
                itemId: updated.itemId || '',
                itemTitle,
                reason: reasonText,
                message,
                adminId: String(req.userId),
                adminName,
                adminAvatar,
                read: false
            });

            io.to(`user_${targetUserId}`).emit('report_resolved_notification', {
                _id: String(notification._id),
                id: String(notification._id),
                type: notification.type,
                reportId: notification.reportId,
                itemId: notification.itemId,
                itemTitle: notification.itemTitle,
                reason: notification.reason,
                message: notification.message,
                adminId: notification.adminId,
                adminName: notification.adminName,
                adminAvatar: notification.adminAvatar,
                read: false,
                createdAt: notification.createdAt
            });
        }

        io.to('admin_support_room').emit('report_updated', enriched);
        io.to('admin_support_room').emit('ranking_updated', { reason: 'report_updated', itemId: updated.itemId || '' });
        await emitOnlineStats(io);
        await emitNotificationsUpdate(io, mongoose.Types.ObjectId.isValid(targetUserId) ? targetUserId : null);

        return res.status(200).json({
            success: true,
            message: nextStatus === 'resolved' ? 'Reporte marcado como concluído!' : 'Reporte reaberto!',
            report: enriched
        });
    } catch (err) {
        console.error('Erro ao concluir/reabrir reporte:', err);
        return res.status(500).json({ error: 'Erro interno ao atualizar reporte' });
    }
});

// Limpar manualmente todos os reportes já concluídos
app.delete('/api/reports/resolved/clear', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await Report.deleteMany({ status: 'resolved' });
        io.to('admin_support_room').emit('reports_cleared', { deleted: result.deletedCount });
        await emitOnlineStats(io);
        await emitNotificationsUpdate(io);

        return res.status(200).json({
            success: true,
            deleted: result.deletedCount,
            message: `${result.deletedCount} reporte(s) concluído(s) removido(s).`
        });
    } catch (err) {
        console.error('Erro ao limpar reportes concluídos:', err);
        return res.status(500).json({ error: 'Erro interno ao limpar reportes' });
    }
});

// Deletar um reporte definitivamente do MongoDB
app.delete('/api/reports/:id', async (req, res) => {
    try {
        const { id } = req.params;
        if (!mongoose.Types.ObjectId.isValid(id)) {
            return res.status(400).json({ error: 'ID de reporte inválido' });
        }

        const deleted = await Report.findByIdAndDelete(id);
        if (!deleted) {
            return res.status(404).json({ error: 'Reporte não encontrado' });
        }

        io.to('admin_support_room').emit('report_deleted', { id: String(deleted._id), itemId: deleted.itemId || '' });
        io.to('admin_support_room').emit('ranking_updated', { reason: 'report_deleted', itemId: deleted.itemId || '' });
        await emitOnlineStats(io);
        await emitNotificationsUpdate(io);

        return res.status(200).json({ success: true, message: 'Reporte deletado com sucesso!' });
    } catch (err) {
        console.error('Erro ao deletar reporte:', err);
        return res.status(500).json({ error: 'Erro interno ao deletar reporte' });
    }
});

// ================= SISTEMA DE LIKE / DISLIKE =================

const InteractionSchema = new mongoose.Schema({
    userId: { type: mongoose.Schema.Types.ObjectId, ref: 'User', required: true },
    itemId: { type: String, required: true },
    type: { type: String, enum: ['LIKE', 'DISLIKE'], required: true },
    createdAt: { type: Date, default: Date.now }
});

InteractionSchema.index({ userId: 1, itemId: 1 }, { unique: true });

const Interaction = mongoose.model('Interaction', InteractionSchema);

app.post('/api/interaction/vote', auth, async (req, res) => {
    try {
        const { itemId, type } = req.body;
        const userId = req.userId;

        if (!itemId || !['LIKE', 'DISLIKE'].includes(type)) {
            return res.status(400).json({ error: 'Dados inválidos. Informe o itemId e type (LIKE ou DISLIKE).' });
        }

        const existingVote = await Interaction.findOne({ userId, itemId });
        let currentStatus = 'NEUTRAL';

        if (existingVote) {
            if (existingVote.type === type) {
                await Interaction.deleteOne({ _id: existingVote._id });
                currentStatus = 'NEUTRAL';
            } else {
                existingVote.type = type;
                await existingVote.save();
                currentStatus = type;
            }
        } else {
            await Interaction.create({ userId, itemId, type });
            currentStatus = type;
        }

        const totalLikes = await Interaction.countDocuments({ itemId, type: 'LIKE' });
        const totalDislikes = await Interaction.countDocuments({ itemId, type: 'DISLIKE' });

        io.emit('item_interaction_updated', {
            itemId: itemId,
            TotalLikes: totalLikes,
            TotalDislikes: totalDislikes
        });
        io.to('admin_support_room').emit('ranking_updated', {
            reason: 'vote',
            itemId: itemId,
            TotalLikes: totalLikes,
            TotalDislikes: totalDislikes
        });
        await emitOnlineStats(io);

        return res.status(200).json({
            success: true,
            CurrentStatus: currentStatus,
            TotalLikes: totalLikes,
            TotalDislikes: totalDislikes
        });

    } catch (err) {
        console.error('Erro ao processar voto:', err);
        return res.status(500).json({ error: 'Erro interno ao processar voto' });
    }
});

app.get('/api/interaction/:itemId', auth, async (req, res) => {
    try {
        const { itemId } = req.params;
        const userId = req.userId;

        const userVote = await Interaction.findOne({ userId, itemId });
        const totalLikes = await Interaction.countDocuments({ itemId, type: 'LIKE' });
        const totalDislikes = await Interaction.countDocuments({ itemId, type: 'DISLIKE' });

        return res.status(200).json({
            success: true,
            CurrentStatus: userVote ? userVote.type : 'NEUTRAL',
            TotalLikes: totalLikes,
            TotalDislikes: totalDislikes
        });

    } catch (err) {
        console.error('Erro ao buscar status de interação:', err);
        return res.status(500).json({ error: 'Erro interno ao buscar interações' });
    }
});

// ================= SISTEMA INTELIGENTE DE PLAYLISTS PERSONALIZADAS =================

const PlaylistSchema = new mongoose.Schema({
    userId: { type: mongoose.Schema.Types.ObjectId, ref: 'User', required: true },
    title: { type: String, required: true },
    type: { type: String, enum: ['MOVIE', 'SERIES', 'MUSIC'], default: 'MOVIE' },
    coverUrl: { type: String, default: "" },
    items: [{
        itemId: { type: String, required: true },
        title: String,
        artist: String,
        coverUrl: String,
        synopsis: String,
        addedAt: { type: Date, default: Date.now }
    }],
    createdAt: { type: Date, default: Date.now },
    updatedAt: { type: Date, default: Date.now }
});

const Playlist = mongoose.model('Playlist', PlaylistSchema);

app.get('/api/playlists', auth, async (req, res) => {
    try {
        const { type } = req.query;
        let query = { userId: req.userId };
        if (type) {
            query.type = type.toUpperCase();
        }

        const playlists = await Playlist.find(query).sort({ updatedAt: -1 });
        return res.status(200).json({ success: true, playlists });
    } catch (err) {
        console.error('Erro ao listar playlists:', err);
        return res.status(500).json({ error: 'Erro interno ao listar playlists' });
    }
});

app.post('/api/playlists', auth, upload.single('cover'), async (req, res) => {
    try {
        const { title, type = 'MOVIE' } = req.body;
        if (!title || !title.trim()) {
            return res.status(400).json({ error: 'O título da playlist é obrigatório.' });
        }

        let coverUrl = req.body.coverUrl || "";
        if (req.file) {
            coverUrl = await handleImageUpload(req.file, "playlists");
        }

        const newPlaylist = await Playlist.create({
            userId: req.userId,
            title: title.trim(),
            type: ['MOVIE', 'SERIES', 'MUSIC'].includes(type.toUpperCase()) ? type.toUpperCase() : 'MOVIE',
            coverUrl,
            items: []
        });

        io.to(`user_${req.userId}`).emit('playlist_created', newPlaylist);
        await emitOnlineStats(io);

        return res.status(201).json({ success: true, playlist: newPlaylist });
    } catch (err) {
        console.error('Erro ao criar playlist:', err);
        return res.status(500).json({ error: 'Erro interno ao criar playlist' });
    }
});

app.put('/api/playlists/:id', auth, upload.single('cover'), async (req, res) => {
    try {
        const { id } = req.params;
        const { title, type } = req.body;

        if (!mongoose.Types.ObjectId.isValid(id)) {
            return res.status(400).json({ error: 'ID de playlist inválido.' });
        }

        const playlist = await Playlist.findOne({ _id: id, userId: req.userId });
        if (!playlist) {
            return res.status(404).json({ error: 'Playlist não encontrada.' });
        }

        if (title && title.trim()) {
            playlist.title = title.trim();
        }
        if (type && ['MOVIE', 'SERIES', 'MUSIC'].includes(type.toUpperCase())) {
            playlist.type = type.toUpperCase();
        }

        if (req.file) {
            if (playlist.coverUrl) {
                await deleteImageFromStorage(playlist.coverUrl);
            }
            playlist.coverUrl = await handleImageUpload(req.file, "playlists");
        } else if (req.body.coverUrl !== undefined) {
            if (playlist.coverUrl && playlist.coverUrl !== req.body.coverUrl) {
                await deleteImageFromStorage(playlist.coverUrl);
            }
            playlist.coverUrl = req.body.coverUrl;
        }

        playlist.updatedAt = new Date();
        await playlist.save();

        io.to(`user_${req.userId}`).emit('playlist_updated', playlist);

        return res.status(200).json({ success: true, playlist });
    } catch (err) {
        console.error('Erro ao atualizar playlist:', err);
        return res.status(500).json({ error: 'Erro interno ao atualizar playlist' });
    }
});

app.post('/api/playlists/:id/items', auth, async (req, res) => {
    try {
        const { id } = req.params;
        const { itemId, title, artist, coverUrl, synopsis } = req.body;

        if (!mongoose.Types.ObjectId.isValid(id) || !itemId) {
            return res.status(400).json({ error: 'ID da playlist ou itemId inválido.' });
        }

        const playlist = await Playlist.findOne({ _id: id, userId: req.userId });
        if (!playlist) {
            return res.status(404).json({ error: 'Playlist não encontrada.' });
        }

        const exists = playlist.items.some(item => item.itemId === itemId);
        if (exists) {
            return res.status(400).json({ error: 'Este item já está salvo nesta playlist.' });
        }

        playlist.items.push({
            itemId,
            title: title || "",
            artist: artist || "",
            coverUrl: coverUrl || "",
            synopsis: synopsis || "",
            addedAt: new Date()
        });
        playlist.updatedAt = new Date();
        await playlist.save();

        io.to(`user_${req.userId}`).emit('playlist_updated', playlist);
        io.to('admin_support_room').emit('ranking_updated', { reason: 'playlist_add', itemId });
        await emitOnlineStats(io);

        return res.status(200).json({ success: true, message: 'Item adicionado com sucesso!', playlist });
    } catch (err) {
        console.error('Erro ao adicionar item à playlist:', err);
        return res.status(500).json({ error: 'Erro interno ao adicionar item' });
    }
});

app.delete('/api/playlists/:id/items/:itemId', auth, async (req, res) => {
    try {
        const { id, itemId } = req.params;

        if (!mongoose.Types.ObjectId.isValid(id)) {
            return res.status(400).json({ error: 'ID da playlist inválido.' });
        }

        const playlist = await Playlist.findOne({ _id: id, userId: req.userId });
        if (!playlist) {
            return res.status(404).json({ error: 'Playlist não encontrada.' });
        }

        const initialLength = playlist.items.length;
        playlist.items = playlist.items.filter(item => item.itemId !== itemId);

        if (playlist.items.length === initialLength) {
            return res.status(404).json({ error: 'Item não encontrado nesta playlist.' });
        }

        playlist.updatedAt = new Date();
        await playlist.save();

        io.to(`user_${req.userId}`).emit('playlist_updated', playlist);
        io.to('admin_support_room').emit('ranking_updated', { reason: 'playlist_remove', itemId });
        await emitOnlineStats(io);

        return res.status(200).json({ success: true, message: 'Item removido com sucesso!', playlist });
    } catch (err) {
        console.error('Erro ao remover item da playlist:', err);
        return res.status(500).json({ error: 'Erro interno ao remover item' });
    }
});

app.delete('/api/playlists/:id', auth, async (req, res) => {
    try {
        const { id } = req.params;

        if (!mongoose.Types.ObjectId.isValid(id)) {
            return res.status(400).json({ error: 'ID de playlist inválido.' });
        }

        const playlist = await Playlist.findOne({ _id: id, userId: req.userId });
        if (!playlist) {
            return res.status(404).json({ error: 'Playlist não encontrada.' });
        }

        if (playlist.coverUrl) {
            await deleteImageFromStorage(playlist.coverUrl);
        }

        await Playlist.deleteOne({ _id: id });

        io.to(`user_${req.userId}`).emit('playlist_deleted', { playlistId: id });
        io.to('admin_support_room').emit('ranking_updated', { reason: 'playlist_delete', itemId: '' });
        await emitOnlineStats(io);

        return res.status(200).json({ success: true, message: 'Playlist deletada com sucesso!' });
    } catch (err) {
        console.error('Erro ao deletar playlist:', err);
        return res.status(500).json({ error: 'Erro interno ao deletar playlist' });
    }
});

// ================= DASHBOARD / RANKING AGREGADO COMPLETO (ADMIN / STUDIO) =================

app.get('/api/admin/interactions/ranking', auth, requireStudioAdmin, async (req, res) => {
    try {
        const now = new Date();
        const sevenDaysAgo = new Date(now.getTime() - 7 * 24 * 60 * 60 * 1000);

        const [
            totalUsers,
            vipUsers,
            newUsers7d,
            totalPlaylists,
            totalReports,
            interactionAgg,
            playlistAgg,
            reportAgg
        ] = await Promise.all([
            User.countDocuments({}),
            User.countDocuments({ plan: 'VIP' }),
            User.countDocuments({ createdAt: { $gte: sevenDaysAgo } }),
            Playlist.countDocuments({}),
            Report.countDocuments({ $or: [{ status: 'pending' }, { status: { $exists: false } }] }),
            Interaction.aggregate([
                {
                    $group: {
                        _id: "$itemId",
                        likes: {
                            $sum: { $cond: [{ $eq: ["$type", "LIKE"] }, 1, 0] }
                        },
                        dislikes: {
                            $sum: { $cond: [{ $eq: ["$type", "DISLIKE"] }, 1, 0] }
                        },
                        lastVoteAt: { $max: "$createdAt" }
                    }
                }
            ]),
            Playlist.aggregate([
                { $unwind: "$items" },
                {
                    $group: {
                        _id: "$items.itemId",
                        playlistSaves: { $sum: 1 },
                        sampleTitle: { $first: "$items.title" },
                        sampleArtist: { $first: "$items.artist" },
                        sampleCover: { $first: "$items.coverUrl" },
                        playlistType: { $first: "$type" }
                    }
                }
            ]),
            Report.aggregate([
                {
                    $match: {
                        itemId: { $exists: true, $ne: null, $ne: "" },
                        $or: [{ status: 'pending' }, { status: { $exists: false } }]
                    }
                },
                {
                    $group: {
                        _id: "$itemId",
                        reports: { $sum: 1 },
                        sampleTitle: { $first: "$title" }
                    }
                }
            ])
        ]);

        const merged = new Map();

        const getOrCreate = (id) => {
            const key = String(id || '').trim();
            if (!key) return null;
            if (!merged.has(key)) {
                merged.set(key, {
                    itemId: key,
                    likes: 0,
                    dislikes: 0,
                    playlistSaves: 0,
                    reports: 0,
                    approvalPercent: 0,
                    score: 0,
                    sampleTitle: "",
                    sampleArtist: "",
                    sampleCover: "",
                    playlistType: "",
                    lastVoteAt: null
                });
            }
            return merged.get(key);
        };

        for (const row of interactionAgg) {
            const entry = getOrCreate(row._id);
            if (!entry) continue;
            entry.likes = row.likes || 0;
            entry.dislikes = row.dislikes || 0;
            entry.lastVoteAt = row.lastVoteAt || null;
        }

        for (const row of playlistAgg) {
            const entry = getOrCreate(row._id);
            if (!entry) continue;
            entry.playlistSaves = row.playlistSaves || 0;
            if (!entry.sampleTitle && row.sampleTitle) entry.sampleTitle = row.sampleTitle;
            if (!entry.sampleArtist && row.sampleArtist) entry.sampleArtist = row.sampleArtist;
            if (!entry.sampleCover && row.sampleCover) entry.sampleCover = row.sampleCover;
            if (!entry.playlistType && row.playlistType) entry.playlistType = row.playlistType;
        }

        for (const row of reportAgg) {
            const entry = getOrCreate(row._id);
            if (!entry) continue;
            entry.reports = row.reports || 0;
            if (!entry.sampleTitle && row.sampleTitle) entry.sampleTitle = row.sampleTitle;
        }

        let totalLikes = 0;
        let totalDislikes = 0;

        const items = Array.from(merged.values()).map(entry => {
            totalLikes += entry.likes;
            totalDislikes += entry.dislikes;
            const totalVotes = entry.likes + entry.dislikes;
            entry.approvalPercent = totalVotes > 0 ? Math.round((entry.likes / totalVotes) * 100) : 0;
            entry.score = (entry.likes * 3) + (entry.playlistSaves * 2) - entry.dislikes;
            return entry;
        });

        items.sort((a, b) => {
            if (b.score !== a.score) return b.score - a.score;
            if (b.likes !== a.likes) return b.likes - a.likes;
            return b.playlistSaves - a.playlistSaves;
        });

        const onlineUsers = countActiveConnections(userActiveSockets);
        const onlineAdmins = countActiveConnections(agentActiveSockets);

        return res.status(200).json({
            success: true,
            serverTime: now.toISOString(),
            stats: {
                onlineUsers,
                onlineAdmins,
                totalOnline: onlineUsers + onlineAdmins,
                totalUsers,
                vipUsers,
                newUsers7d,
                totalPlaylists,
                totalReports,
                totalLikes,
                totalDislikes
            },
            items
        });
    } catch (err) {
        console.error('[ADMIN RANKING ERRO]:', err);
        return res.status(500).json({ success: false, error: 'Erro ao montar ranking completo.' });
    }
});

// ================= GERENCIADOR MONGODB COMPLETO (PROTEGIDO: API_KEY + JWT + STUDIO) =================

function parseDocId(rawId) {
    if (!rawId) return null;
    if (typeof rawId === 'object' && rawId.$oid) {
        return mongoose.Types.ObjectId.isValid(rawId.$oid)
            ? new mongoose.Types.ObjectId(rawId.$oid)
            : rawId.$oid;
    }
    const str = String(rawId).trim();
    if (!str) return null;
    return mongoose.Types.ObjectId.isValid(str)
        ? new mongoose.Types.ObjectId(str)
        : str;
}

function isValidCollectionName(name) {
    return typeof name === 'string' && name.trim().length > 0 && !name.startsWith('system.');
}

app.get('/api/admin/collections', auth, requireStudioAdmin, async (req, res) => {
    try {
        const cols = await mongoose.connection.db.listCollections().toArray();
        const names = cols
            .map(c => c.name)
            .filter(isValidCollectionName)
            .sort((a, b) => a.localeCompare(b));
        return res.json({ success: true, count: names.length, collections: names });
    } catch (err) {
        console.error('[ADMIN COLLECTIONS LIST ERRO]:', err);
        return res.status(500).json({ error: err.message });
    }
});

app.post('/api/admin/collections', auth, requireStudioAdmin, async (req, res) => {
    try {
        const name = (req.body.name || '').trim();
        if (!isValidCollectionName(name)) {
            return res.status(400).json({ error: 'Nome de coleção inválido.' });
        }
        const exists = await mongoose.connection.db.listCollections({ name }).toArray();
        if (exists.length > 0) {
            return res.status(400).json({ error: 'Essa coleção já existe.' });
        }
        await mongoose.connection.db.createCollection(name);
        return res.status(201).json({ success: true, name });
    } catch (err) {
        console.error('[ADMIN COLLECTIONS CREATE ERRO]:', err);
        return res.status(500).json({ error: err.message });
    }
});

app.delete('/api/admin/collections/:name', auth, requireStudioAdmin, async (req, res) => {
    try {
        const name = req.params.name;
        if (!isValidCollectionName(name)) {
            return res.status(400).json({ error: 'Nome de coleção inválido.' });
        }
        await mongoose.connection.db.dropCollection(name);
        return res.json({ success: true, message: `Coleção "${name}" excluída com sucesso.` });
    } catch (err) {
        console.error('[ADMIN COLLECTIONS DROP ERRO]:', err);
        return res.status(500).json({ error: err.message });
    }
});

app.get('/api/admin/collections/:name/json', auth, requireStudioAdmin, async (req, res) => {
    try {
        const name = req.params.name;
        if (!isValidCollectionName(name)) {
            return res.status(400).json({ error: 'Nome de coleção inválido.' });
        }
        const col = mongoose.connection.db.collection(name);
        const docs = await col.find({}).toArray();
        return res.json({ success: true, count: docs.length, documents: docs });
    } catch (err) {
        console.error('[ADMIN EXPORT JSON ERRO]:', err);
        return res.status(500).json({ error: err.message });
    }
});

app.put('/api/admin/collections/:name/sync', auth, requireStudioAdmin, async (req, res) => {
    try {
        const name = req.params.name;
        if (!isValidCollectionName(name)) {
            return res.status(400).json({ error: 'Nome de coleção inválido.' });
        }

        const editedDocs = Array.isArray(req.body) ? req.body : req.body.documents;
        if (!Array.isArray(editedDocs)) {
            return res.status(400).json({ error: 'Envie um array JSON válido.' });
        }

        const col = mongoose.connection.db.collection(name);
        const existingDocs = await col.find({}).toArray();

        const existingMap = new Map();
        for (const doc of existingDocs) {
            existingMap.set(String(doc._id), JSON.stringify(doc));
        }

        const seenIds = new Set();
        let inserted = 0;
        let updated = 0;
        let deleted = 0;

        for (const item of editedDocs) {
            if (!item || typeof item !== 'object') continue;
            const parsedId = parseDocId(item._id);
            const idKey = parsedId ? String(parsedId) : null;

            if (!idKey || !existingMap.has(idKey)) {
                const newDoc = { ...item };
                if (parsedId) newDoc._id = parsedId;
                else delete newDoc._id;
                await col.insertOne(newDoc);
                inserted++;
            } else {
                seenIds.add(idKey);
                const toCompare = { ...item, _id: parsedId };
                if (JSON.stringify(toCompare) !== existingMap.get(idKey)) {
                    const replaceDoc = { ...item };
                    delete replaceDoc._id;
                    await col.replaceOne({ _id: parsedId }, replaceDoc);
                    updated++;
                }
            }
        }

        for (const [oldIdStr] of existingMap.entries()) {
            if (!seenIds.has(oldIdStr)) {
                const oldParsedId = parseDocId(oldIdStr);
                await col.deleteOne({ _id: oldParsedId });
                deleted++;
            }
        }

        return res.json({ success: true, inserted, updated, deleted });
    } catch (err) {
        console.error('[ADMIN SYNC JSON ERRO]:', err);
        return res.status(500).json({ error: err.message });
    }
});

app.post('/api/admin/collections/:name/docs', auth, requireStudioAdmin, async (req, res) => {
    try {
        const name = req.params.name;
        if (!isValidCollectionName(name)) {
            return res.status(400).json({ error: 'Nome de coleção inválido.' });
        }
        const doc = { ...req.body };
        if (doc._id) doc._id = parseDocId(doc._id);
        const result = await mongoose.connection.db.collection(name).insertOne(doc);
        return res.status(201).json({ success: true, id: result.insertedId });
    } catch (err) {
        console.error('[ADMIN DOC CREATE ERRO]:', err);
        return res.status(500).json({ error: err.message });
    }
});

app.put('/api/admin/collections/:name/docs/:id', auth, requireStudioAdmin, async (req, res) => {
    try {
        const name = req.params.name;
        if (!isValidCollectionName(name)) {
            return res.status(400).json({ error: 'Nome de coleção inválido.' });
        }
        const parsedId = parseDocId(req.params.id);
        const doc = { ...req.body };
        delete doc._id;
        await mongoose.connection.db.collection(name).replaceOne({ _id: parsedId }, doc);
        return res.json({ success: true });
    } catch (err) {
        console.error('[ADMIN DOC UPDATE ERRO]:', err);
        return res.status(500).json({ error: err.message });
    }
});

app.post('/api/admin/collections/:name/docs/:id/copy', auth, requireStudioAdmin, async (req, res) => {
    try {
        const name = req.params.name;
        if (!isValidCollectionName(name)) {
            return res.status(400).json({ error: 'Nome de coleção inválido.' });
        }
        const col = mongoose.connection.db.collection(name);
        const parsedId = parseDocId(req.params.id);
        const original = await col.findOne({ _id: parsedId });
        if (!original) {
            return res.status(404).json({ error: 'Documento não encontrado.' });
        }
        delete original._id;
        const result = await col.insertOne(original);
        return res.status(201).json({ success: true, id: result.insertedId });
    } catch (err) {
        console.error('[ADMIN DOC COPY ERRO]:', err);
        return res.status(500).json({ error: err.message });
    }
});

app.delete('/api/admin/collections/:name/docs/:id', auth, requireStudioAdmin, async (req, res) => {
    try {
        const name = req.params.name;
        if (!isValidCollectionName(name)) {
            return res.status(400).json({ error: 'Nome de coleção inválido.' });
        }
        const parsedId = parseDocId(req.params.id);
        const result = await mongoose.connection.db.collection(name).deleteOne({ _id: parsedId });
        if (result.deletedCount === 0) {
            return res.status(404).json({ error: 'Documento não encontrado.' });
        }
        return res.json({ success: true });
    } catch (err) {
        console.error('[ADMIN DOC DELETE ERRO]:', err);
        return res.status(500).json({ error: err.message });
    }
});

app.post('/api/admin/collections/:name/bulk-delete', auth, requireStudioAdmin, async (req, res) => {
    try {
        const name = req.params.name;
        if (!isValidCollectionName(name)) {
            return res.status(400).json({ error: 'Nome de coleção inválido.' });
        }
        const ids = Array.isArray(req.body.ids) ? req.body.ids.map(parseDocId).filter(Boolean) : [];
        if (ids.length === 0) {
            return res.status(400).json({ error: 'Informe uma lista de IDs válida.' });
        }
        const result = await mongoose.connection.db.collection(name).deleteMany({ _id: { $in: ids } });
        return res.json({ success: true, deleted: result.deletedCount });
    } catch (err) {
        console.error('[ADMIN BULK DELETE ERRO]:', err);
        return res.status(500).json({ error: err.message });
    }
});

// ================= TRADUTOR LINEAR B + MÁSCARA HAN (MAPA DINÂMICO STUDIO) =================

const LINEAR_B_CHAR_TO_SYM = {
    "A": "𐂑", "B": "𐂧", "C": "𐂃", "D": "𐂵", "E": "𐂜", "F": "𐂩",
    "G": "𐂈", "H": "𐂺", "I": "𐂞", "J": "𐂀", "K": "𐂳", "L": "𐂏",
    "M": "𐂡", "N": "𐂆", "O": "𐂸", "P": "𐂒", "Q": "𐂪", "R": "𐂄",
    "S": "𐂼", "T": "𐂚", "U": "𐂍", "V": "𐂥", "W": "𐂗", "X": "𐂰",
    "Y": "𐂂", "Z": "𐂷",

    "a": "𐂫", "b": "𐂉", "c": "𐂾", "d": "𐂕", "e": "𐂲", "f": "𐂁",
    "g": "𐂦", "h": "𐂊", "i": "𐂹", "j": "𐂠", "k": "𐂎", "l": "𐂻",
    "m": "𐂅", "n": "𐂨", "o": "𐂖", "p": "𐂬", "q": "𐂇", "r": "𐂴",
    "s": "𐂟", "t": "𐂋", "u": "𐂽", "v": "𐂝", "w": "𐂤", "x": "𐂌",
    "y": "𐂱", "z": "𐂙",

    "0": "𐂓", "1": "𐂯", "2": "𐂘", "3": "𐂢", "4": "𐂔",
    "5": "𐂮", "6": "𐂣", "7": "𐂐", "8": "𐃄", "9": "𐃅",

    "-": "𐂿", "_": "𐃀", ".": "𐃁", "/": "𐃂", ":": "𐃃"
};

const CHAR_TO_HAN = (() => {
    const map = {};
    const hanUpper = "龙虎山水火风雷电天地星月日云雨雪雾霜光影金木土石玉冰";
    for (let i = 0; i < hanUpper.length; i++) {
        map[String.fromCharCode(65 + i)] = hanUpper[i];
    }

    const hanLower = "春夏秋冬东南西北中上下左右前后内外高低长短大小多少新";
    for (let i = 0; i < hanLower.length; i++) {
        map[String.fromCharCode(97 + i)] = hanLower[i];
    }

    const hanDigits = "甲乙丙丁戊己庚辛壬癸";
    for (let i = 0; i < hanDigits.length; i++) {
        map[String.fromCharCode(48 + i)] = hanDigits[i];
    }

    map[String.fromCharCode(45)] = "心";
    map[String.fromCharCode(95)] = "意";
    map[String.fromCharCode(46)] = "道";
    map[String.fromCharCode(47)] = "门";
    map[String.fromCharCode(58)] = "路";
    return map;
})();

const SYM_TO_HAN_MAP = {};
for (const [realChar, sym] of Object.entries(LINEAR_B_CHAR_TO_SYM)) {
    SYM_TO_HAN_MAP[sym] = CHAR_TO_HAN[realChar] || realChar;
}

function encodeToLinearB(value) {
    if (!value) return "";
    let out = "";
    for (const ch of String(value)) {
        out += LINEAR_B_CHAR_TO_SYM[ch] || ch;
    }
    return out;
}

function buildSyncMapResponse(creds) {
    return {
        success: true,
        map: SYM_TO_HAN_MAP,
        payload: {
            bunny: {
                zone: encodeToLinearB(creds.bunny?.zone),
                endpoint: encodeToLinearB(creds.bunny?.endpoint),
                key: encodeToLinearB(creds.bunny?.key),
                pullZone: encodeToLinearB(creds.bunny?.pullZone)
            },
            streamtape: {
                login: encodeToLinearB(creds.streamtape?.login),
                key: encodeToLinearB(creds.streamtape?.key)
            },
            r2: {
                accountId: encodeToLinearB(creds.r2?.accountId),
                apiToken: encodeToLinearB(creds.r2?.apiToken),
                bucket: encodeToLinearB(creds.r2?.bucket),
                publicUrl: encodeToLinearB(creds.r2?.publicUrl)
            }
        }
    };
}

// ================= CONTROLE DE DISPOSITIVOS SUPERUSER (COLEÇÃO: superuser) =================
const SuperUserSchema = new mongoose.Schema({
    deviceId: { type: String, required: true, unique: true, trim: true },
    model: { type: String, default: "", trim: true },
    userId: { type: mongoose.Schema.Types.ObjectId, ref: 'User', default: null },
    allowRoot: { type: Boolean, default: false },
    lastSeen: { type: Date, default: Date.now },
    createdAt: { type: Date, default: Date.now }
});

const SuperUser = mongoose.model('SuperUser', SuperUserSchema, 'superuser');

app.post('/api/studio/sync-map', auth, requireStudioAdmin, async (req, res) => {
    try {
        const deviceId = String(req.headers['x-device-id'] || req.body?.deviceId || '').trim();
        const deviceModel = String(req.headers['x-device-model'] || req.body?.deviceModel || '').trim();

        let allowRoot = false;

        if (deviceId) {
            const record = await SuperUser.findOneAndUpdate(
                { deviceId },
                {
                    $setOnInsert: {
                        deviceId,
                        allowRoot: false,
                        createdAt: new Date()
                    },
                    $set: {
                        model: deviceModel,
                        userId: req.userId || null,
                        lastSeen: new Date()
                    }
                },
                { new: true, upsert: true }
            );

            allowRoot = Boolean(record.allowRoot);
        }

        const data = buildSyncMapResponse({
            bunny: {
                zone: process.env.BUNNY_STORAGE_ZONE || "",
                endpoint: process.env.BUNNY_STORAGE_ENDPOINT || "",
                key: process.env.BUNNY_API_KEY || "",
                pullZone: process.env.BUNNY_PULL_ZONE_URL || ""
            },
            streamtape: {
                login: process.env.STREAMTAPE_LOGIN || "",
                key: process.env.STREAMTAPE_KEY || ""
            },
            r2: {
                accountId: process.env.R2_ACCOUNT_ID || "",
                apiToken: process.env.R2_API_TOKEN || "",
                bucket: process.env.R2_CATALOG_BUCKET || "",
                publicUrl: process.env.R2_PUBLIC_URL || ""
            }
        });

        data.allowRoot = allowRoot;

        return res.status(200).json(data);
    } catch (err) {
        console.error('[STUDIO SYNC-MAP ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao sincronizar mapa de tradução.' });
    }
});

// ================= SISTEMA DE SEGURANÇA POR SETORES (SLOTS DINÂMICOS + MESTRE T9) =================

const SectorKeySchema = new mongoose.Schema({
    slot_code: { type: String, required: true, unique: true, trim: true },
    label: { type: String, default: "", trim: true },
    icon: { type: String, default: "", trim: true },
    pinHash: { type: String, default: "" },
    remember: { type: Boolean, default: false },
    version: { type: Number, default: 1 },
    updatedAt: { type: Date, default: Date.now }
});

const SectorKey = mongoose.model('SectorKey', SectorKeySchema);

const T9_DIGIT_TO_LETTER = {
    '0': 'X',
    '1': 'Q',
    '2': 'A',
    '3': 'D',
    '4': 'G',
    '5': 'J',
    '6': 'M',
    '7': 'P',
    '8': 'T',
    '9': 'W'
};

function convertPinToT9(pin) {
    return String(pin || '')
        .trim()
        .split('')
        .map(ch => T9_DIGIT_TO_LETTER[ch] || '')
        .join('')
        .toUpperCase();
}

function requireMasterSectorToken(req, res, next) {
    const token = req.headers.authorization?.replace('Bearer ', '');
    if (!token) {
        return res.status(401).json({ error: 'Token mestre ausente.' });
    }
    try {
        const decoded = jwt.verify(token, JWT_SECRET);
        if (decoded.role !== 'sector_master') {
            return res.status(403).json({ error: 'Acesso negado: requer sessão mestre de segurança.' });
        }
        req.masterSession = decoded;
        next();
    } catch (err) {
        return res.status(401).json({ error: 'Sessão mestre expirada ou inválida.' });
    }
}

app.post('/api/security/verify-master', (req, res) => {
    const { pin } = req.body || {};
    if (!pin || typeof pin !== 'string' || pin.trim().length < 4) {
        return res.status(400).json({ success: false, error: 'PIN inválido.' });
    }

    const t9Attempt = convertPinToT9(pin);
    if (t9Attempt !== MASTER_PIN_T9) {
        return res.status(403).json({ success: false, error: 'Senha mestre incorreta.' });
    }

    const masterToken = jwt.sign(
        { role: 'sector_master', iat: Math.floor(Date.now() / 1000) },
        JWT_SECRET,
        { expiresIn: '2h' }
    );

    return res.status(200).json({ success: true, token: masterToken });
});

app.post('/api/security/sync', requireMasterSectorToken, async (req, res) => {
    try {
        const sectors = Array.isArray(req.body?.sectors) ? req.body.sectors : [];
        let createdOrChecked = 0;

        for (const item of sectors) {
            const slotCode = String(item?.slot_code || '').trim();
            if (!slotCode) continue;

            const label = String(item?.label || slotCode).trim();
            const icon = String(item?.icon || '').trim();
            const remember = Boolean(item?.remember);

            await SectorKey.updateOne(
                { slot_code: slotCode },
                {
                    $setOnInsert: {
                        slot_code: slotCode,
                        pinHash: "",
                        version: 1,
                        updatedAt: new Date()
                    },
                    $set: {
                        label,
                        icon,
                        remember
                    }
                },
                { upsert: true }
            );
            createdOrChecked++;
        }

        return res.status(200).json({ success: true, synced: createdOrChecked });
    } catch (err) {
        console.error('[SECURITY SYNC ERRO]:', err);
        return res.status(500).json({ success: false, error: 'Erro ao sincronizar setores.' });
    }
});

app.get('/api/security/sectors', requireMasterSectorToken, async (req, res) => {
    try {
        const docs = await SectorKey.find({}).sort({ slot_code: 1 }).lean();
        const sectors = docs.map(doc => ({
            slot_code: doc.slot_code,
            label: doc.label || doc.slot_code,
            icon: doc.icon || "",
            remember: Boolean(doc.remember),
            has_pin: Boolean(doc.pinHash && doc.pinHash.length > 0),
            version: doc.version || 1,
            updatedAt: doc.updatedAt
        }));
        return res.status(200).json({ success: true, sectors });
    } catch (err) {
        console.error('[SECURITY LIST ERRO]:', err);
        return res.status(500).json({ success: false, error: 'Erro ao listar setores.' });
    }
});

app.put('/api/security/sectors/:code', requireMasterSectorToken, async (req, res) => {
    try {
        const slotCode = String(req.params.code || '').trim();
        const { pin, label } = req.body || {};

        if (!slotCode) {
            return res.status(400).json({ success: false, error: 'Código do setor inválido.' });
        }
        if (!pin || String(pin).trim().length !== 4) {
            return res.status(400).json({ success: false, error: 'O PIN deve conter 4 dígitos.' });
        }

        const pinHash = await bcrypt.hash(String(pin).trim(), 10);
        const setFields = {
            pinHash,
            updatedAt: new Date()
        };
        if (typeof label === 'string' && label.trim().length > 0) {
            setFields.label = label.trim();
        }

        const updated = await SectorKey.findOneAndUpdate(
            { slot_code: slotCode },
            {
                $set: setFields,
                $inc: { version: 1 }
            },
            { new: true, upsert: true }
        );

        return res.status(200).json({
            success: true,
            slot_code: updated.slot_code,
            version: updated.version
        });
    } catch (err) {
        console.error('[SECURITY UPDATE ERRO]:', err);
        return res.status(500).json({ success: false, error: 'Erro ao atualizar senha do setor.' });
    }
});

app.get('/api/security/sector-version/:code', async (req, res) => {
    try {
        const slotCode = String(req.params.code || '').trim();
        const sector = await SectorKey.findOne({ slot_code: slotCode })
            .select('version pinHash')
            .lean();

        if (!sector) {
            return res.status(200).json({
                success: true,
                has_pin: false,
                version: 1
            });
        }

        const hasPin = Boolean(sector.pinHash && sector.pinHash.length > 0);
        return res.status(200).json({
            success: true,
            has_pin: hasPin,
            version: sector.version || 1
        });
    } catch (err) {
        console.error('[SECURITY VERSION ERRO]:', err);
        return res.status(500).json({ success: false, has_pin: false, version: -1 });
    }
});

app.post('/api/security/verify-sector', async (req, res) => {
    try {
        const slotCode = String(req.body?.slot_code || '').trim();
        const label = String(req.body?.label || slotCode).trim();
        const pin = String(req.body?.pin || '').trim();

        if (!slotCode) {
            return res.status(400).json({ authorized: false, error: 'Informe o setor.' });
        }

        const sector = await SectorKey.findOneAndUpdate(
            { slot_code: slotCode },
            {
                $setOnInsert: {
                    slot_code: slotCode,
                    label,
                    icon: "",
                    pinHash: "",
                    remember: false,
                    version: 1,
                    updatedAt: new Date()
                }
            },
            { new: true, upsert: true }
        );

        if (!sector.pinHash || sector.pinHash.length === 0) {
            return res.status(200).json({
                authorized: true,
                token: "NO_PIN",
                version: sector.version || 1
            });
        }

        if (!pin) {
            return res.status(400).json({ authorized: false, error: 'Informe o PIN.' });
        }

        const ok = await bcrypt.compare(pin, sector.pinHash);
        if (!ok) {
            return res.status(403).json({ authorized: false, error: 'Senha incorreta para este setor.' });
        }

        const sectorToken = jwt.sign(
            { role: 'sector_access', slot_code: slotCode, version: sector.version },
            JWT_SECRET,
            { expiresIn: '30d' }
        );

        return res.status(200).json({
            authorized: true,
            token: sectorToken,
            version: sector.version || 1
        });
    } catch (err) {
        console.error('[SECURITY VERIFY-SECTOR ERRO]:', err);
        return res.status(500).json({ authorized: false, error: 'Erro ao validar senha do setor.' });
    }
});

// ================= GERENCIAMENTO BUNNY.NET ACCOUNT API (PROTEGIDO: API_KEY + JWT + STUDIO) =================
// Configure no Render: BUNNY_ACCOUNT_API_KEY = sua API Key principal da conta (Account Settings -> API)
// Esta chave NUNCA é enviada ao aplicativo (não entra no /api/studio/sync-map).

const BUNNY_API_BASE = "https://api.bunny.net";

async function bunnyAccountRequest(endpoint, method = 'GET', body = null) {
    const accountKey = (process.env.BUNNY_ACCOUNT_API_KEY || "").trim();
    if (!accountKey) {
        return {
            ok: false,
            status: 500,
            data: { error: 'Variável BUNNY_ACCOUNT_API_KEY não configurada no servidor Render.' }
        };
    }

    const options = {
        method,
        headers: {
            'AccessKey': accountKey,
            'Accept': 'application/json',
            'Content-Type': 'application/json'
        }
    };

    if (body !== null && method !== 'GET' && method !== 'HEAD') {
        options.body = JSON.stringify(body);
    }

    const response = await fetch(`${BUNNY_API_BASE}${endpoint}`, options);
    const rawText = await response.text();

    let parsedData;
    try {
        parsedData = rawText ? JSON.parse(rawText) : { success: response.ok };
    } catch {
        parsedData = { raw: rawText };
    }

    return {
        ok: response.ok,
        status: response.status,
        data: parsedData
    };
}

// --- Faturamento e Saldo ---
app.get('/api/admin/bunny/billing', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest('/billing', 'GET');
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY BILLING ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao consultar faturamento no bunny.net.' });
    }
});

// --- Estatísticas e Gráficos (repassa query params: dateFrom, dateTo, pullZone, serverZoneId, hourly, etc.) ---
app.get('/api/admin/bunny/statistics', auth, requireStudioAdmin, async (req, res) => {
    try {
        const query = new URLSearchParams(req.query).toString();
        const endpoint = query ? `/statistics?${query}` : '/statistics';
        const result = await bunnyAccountRequest(endpoint, 'GET');
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY STATISTICS ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao consultar estatísticas no bunny.net.' });
    }
});

// --- Pull Zones (CDN) ---
app.get('/api/admin/bunny/pullzone', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest('/pullzone', 'GET');
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY PULLZONE LIST ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao listar Pull Zones.' });
    }
});

app.get('/api/admin/bunny/pullzone/:id', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest(`/pullzone/${encodeURIComponent(req.params.id)}`, 'GET');
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY PULLZONE GET ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao buscar Pull Zone.' });
    }
});

app.post('/api/admin/bunny/pullzone', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest('/pullzone', 'POST', req.body);
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY PULLZONE CREATE ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao criar Pull Zone.' });
    }
});

app.post('/api/admin/bunny/pullzone/:id', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest(`/pullzone/${encodeURIComponent(req.params.id)}`, 'POST', req.body);
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY PULLZONE UPDATE ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao atualizar Pull Zone.' });
    }
});

app.delete('/api/admin/bunny/pullzone/:id', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest(`/pullzone/${encodeURIComponent(req.params.id)}`, 'DELETE');
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY PULLZONE DELETE ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao excluir Pull Zone.' });
    }
});

app.post('/api/admin/bunny/pullzone/:id/purge', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest(`/pullzone/${encodeURIComponent(req.params.id)}/purgeCache`, 'POST');
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY PULLZONE PURGE ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao limpar cache da Pull Zone.' });
    }
});

// --- Storage Zones ---
app.get('/api/admin/bunny/storagezone', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest('/storagezone', 'GET');
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY STORAGEZONE LIST ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao listar Storage Zones.' });
    }
});

app.get('/api/admin/bunny/storagezone/:id', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest(`/storagezone/${encodeURIComponent(req.params.id)}`, 'GET');
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY STORAGEZONE GET ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao buscar Storage Zone.' });
    }
});

app.post('/api/admin/bunny/storagezone', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest('/storagezone', 'POST', req.body);
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY STORAGEZONE CREATE ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao criar Storage Zone.' });
    }
});

app.post('/api/admin/bunny/storagezone/:id', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest(`/storagezone/${encodeURIComponent(req.params.id)}`, 'POST', req.body);
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY STORAGEZONE UPDATE ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao atualizar Storage Zone.' });
    }
});

app.delete('/api/admin/bunny/storagezone/:id', auth, requireStudioAdmin, async (req, res) => {
    try {
        const result = await bunnyAccountRequest(`/storagezone/${encodeURIComponent(req.params.id)}`, 'DELETE');
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY STORAGEZONE DELETE ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao excluir Storage Zone.' });
    }
});

// --- Purge de URL específica ---
app.post('/api/admin/bunny/purge', auth, requireStudioAdmin, async (req, res) => {
    try {
        const targetUrl = String(req.body?.url || req.query?.url || '').trim();
        if (!targetUrl) {
            return res.status(400).json({ error: 'Informe a URL para limpar o cache.' });
        }
        const result = await bunnyAccountRequest(`/purge?url=${encodeURIComponent(targetUrl)}`, 'POST');
        return res.status(result.status).json(result.data);
    } catch (err) {
        console.error('[BUNNY PURGE URL ERRO]:', err);
        return res.status(500).json({ error: 'Erro ao limpar cache da URL.' });
    }
});

// ================= FIM DAS ROTAS =================

server.listen(PORT, '0.0.0.0', () => {
    console.log(`🚀 Servidor unificado do Prime Studio rodando na porta ${PORT}`);
});
