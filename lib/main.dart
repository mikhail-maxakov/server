import 'package:flutter/material.dart';
import 'dart:io';
import 'dart:convert';
import 'package:shelf/shelf.dart';
import 'package:shelf/shelf_io.dart' as shelf_io;
import 'package:shelf_web_socket/shelf_web_socket.dart';
import 'package:web_socket_channel/web_socket_channel.dart';
import 'package:uuid/uuid.dart';

void main() {
  runApp(const KrotServerApp());
}

class KrotServerApp extends StatelessWidget {
  const KrotServerApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'К.Р.О.Т. Сервер',
      debugShowCheckedModeBanner: false,
      theme: ThemeData.dark().copyWith(
        scaffoldBackgroundColor: Colors.black,
      ),
      home: const ServerControlScreen(),
    );
  }
}

class ServerControlScreen extends StatefulWidget {
  const ServerControlScreen({super.key});

  @override
  State<ServerControlScreen> createState() => _ServerControlScreenState();
}

class _ServerControlScreenState extends State<ServerControlScreen> {
  bool _isRunning = false;
  final List<String> _logs = [];
  final TextEditingController _portController = TextEditingController(text: '8081');
  String _localIp = 'Загрузка...';
  String _publicIp = 'Загрузка...';

  HttpServer? _server;

  @override
  void initState() {
    super.initState();
    _getIps();
  }

  Future<void> _getIps() async {
    await _getLocalIp();
    await _getPublicIp();
  }

  Future<void> _getLocalIp() async {
    try {
      final interfaces = await NetworkInterface.list();
      for (var interface in interfaces) {
        for (var addr in interface.addresses) {
          if (addr.type == InternetAddressType.IPv4 && 
              !addr.address.startsWith('127.')) {
            if (mounted) {
              setState(() => _localIp = addr.address);
            }
            return;
          }
        }
      }
      if (mounted) setState(() => _localIp = 'Не найден');
    } catch (e) {
      if (mounted) setState(() => _localIp = 'Ошибка');
    }
  }

  Future<void> _getPublicIp() async {
    try {
      final client = HttpClient();
      final request = await client.getUrl(Uri.parse('https://api.ipify.org'));
      final response = await request.close();
      final data = await response.transform(utf8.decoder).join();
      if (mounted) setState(() => _publicIp = data.trim());
      client.close();
    } catch (e) {
      if (mounted) setState(() => _publicIp = 'Ошибка');
    }
  }

  void _addLog(String message) {
    if (!mounted) return;
    setState(() {
      _logs.insert(0, '[${_timestamp()}] $message');
      if (_logs.length > 100) _logs.removeLast();
    });
  }

  String _timestamp() {
    final now = DateTime.now();
    return '${now.hour.toString().padLeft(2, '0')}:${now.minute.toString().padLeft(2, '0')}:${now.second.toString().padLeft(2, '0')}';
  }

  Future<void> _startServer() async {
    final port = int.tryParse(_portController.text);
    if (port == null) {
      _addLog('ОШИБКА: Неверный порт');
      return;
    }

    setState(() => _isRunning = true);
    _addLog('═══════════════════════════════════════════');
    _addLog('ЗАПУСК СЕРВЕРА К.Р.О.Т. на порту $port');
    _addLog('═══════════════════════════════════════════');

    try {
      final handler = _buildHandler();
      _server = await shelf_io.serve(handler, InternetAddress.anyIPv4, port);
      
      _addLog('✅ СЕРВЕР ЗАПУЩЕН');
      _addLog('📍 Локальный доступ: ws://$_localIp:$port');
      _addLog('📍 Публичный доступ: ws://$_publicIp:$port');
      _addLog('📍 Через DuckDNS: ws://krot-server.duckdns.org:$port');
      _addLog('────────────────────────────────────────');
      _addLog('💡 Введите этот адрес в приложении:');
      _addLog('   krot-server.duckdns.org');
      _addLog('═══════════════════════════════════════════');
      
    } catch (e) {
      _addLog('❌ ОШИБКА: $e');
      setState(() => _isRunning = false);
    }
  }

  Handler _buildHandler() {
    final connections = <String, WebSocketChannel>{};
    final users = <String, Map>{};
    final messages = <Map>[];
    const uuid = Uuid();

    return webSocketHandler((WebSocketChannel channel, String protocol) {
      String? userId;
      _addLog('🔌 НОВОЕ ПОДКЛЮЧЕНИЕ');

      channel.stream.listen(
        (data) {
          try {
            final json = jsonDecode(data);
            final type = json['type'];

            if (type == 'register') {
              final phone = json['phone'];
              if (users.containsKey(phone)) {
                channel.sink.add(jsonEncode({'type': 'error', 'message': 'Пользователь существует'}));
                return;
              }
              userId = uuid.v4();
              users[phone] = {
                'id': userId,
                'username': json['username'],
                'phone': phone,
                'password': json['password'],
              };
              connections[userId!] = channel;
              _addLog('📝 РЕГИСТРАЦИЯ: ${json['username']}');
              channel.sink.add(jsonEncode({
                'type': 'register_success',
                'user': {'id': userId, 'username': json['username'], 'phone': phone},
              }));
            }
            else if (type == 'login') {
              final phone = json['phone'];
              final user = users[phone];
              if (user == null || user['password'] != json['password']) {
                channel.sink.add(jsonEncode({'type': 'error', 'message': 'Неверные данные'}));
                return;
              }
              userId = user['id'];
              connections[userId!] = channel;
              _addLog('🔑 ВХОД: ${user['username']}');
              channel.sink.add(jsonEncode({
                'type': 'login_success',
                'user': {'id': userId, 'username': user['username'], 'phone': phone},
              }));
            }
            else if (type == 'send_message') {
              final message = {
                'id': uuid.v4(),
                'text': json['text'],
                'senderId': json['senderId'],
                'senderName': json['senderName'],
                'receiverId': json['receiverId'],
                'receiverName': json['receiverName'],
                'timestamp': DateTime.now().toIso8601String(),
              };
              messages.add(message);
              _addLog('💬 СООБЩЕНИЕ: ${json['senderName']} -> ${json['receiverName']}');
              
              final receiver = connections[message['receiverId']];
              if (receiver != null) {
                receiver.sink.add(jsonEncode({'type': 'new_message', 'message': message}));
              }
              final sender = connections[message['senderId']];
              if (sender != null) {
                sender.sink.add(jsonEncode({'type': 'message_sent', 'message': message}));
              }
            }
            else if (type == 'get_messages') {
              final userId1 = json['userId1'];
              final userId2 = json['userId2'];
              final userMessages = messages.where((m) =>
                (m['senderId'] == userId1 && m['receiverId'] == userId2) ||
                (m['senderId'] == userId2 && m['receiverId'] == userId1)
              ).toList();
              channel.sink.add(jsonEncode({'type': 'messages_list', 'messages': userMessages}));
            }
            else if (type == 'get_users') {
              final usersList = users.values.map((u) => {
                'id': u['id'],
                'username': u['username'],
                'phone': u['phone'],
                'isOnline': connections.containsKey(u['id']),
              }).toList();
              channel.sink.add(jsonEncode({'type': 'users_list', 'users': usersList}));
            }
          } catch (e) {
            _addLog('⚠️ ОШИБКА: $e');
          }
        },
        onDone: () {
          if (userId != null) {
            connections.remove(userId);
            _addLog('🔌 ОТКЛЮЧЕНИЕ');
          }
        },
      );
    });
  }

  void _stopServer() {
    _server?.close();
    setState(() => _isRunning = false);
    _addLog('🛑 СЕРВЕР ОСТАНОВЛЕН');
  }

  @override
  void dispose() {
    _server?.close();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      backgroundColor: Colors.black,
      body: SafeArea(
        child: Padding(
          padding: const EdgeInsets.all(24.0),
          child: Column(
            children: [
              // Заголовок
              Container(
                padding: const EdgeInsets.all(20),
                child: Column(
                  children: [
                    Container(
                      width: 80,
                      height: 80,
                      decoration: BoxDecoration(
                        shape: BoxShape.circle,
                        color: _isRunning ? Colors.green.shade900 : Colors.red.shade900,
                        border: Border.all(color: Colors.white24),
                      ),
                      child: const Center(
                        child: Text(
                          'К',
                          style: TextStyle(fontSize: 40, color: Colors.white),
                        ),
                      ),
                    ),
                    const SizedBox(height: 16),
                    const Text(
                      'К.Р.О.Т. СЕРВЕР',
                      style: TextStyle(fontSize: 18, letterSpacing: 4, color: Colors.white),
                    ),
                    const SizedBox(height: 8),
                    Text(
                      _isRunning ? '● АКТИВЕН' : '○ ОСТАНОВЛЕН',
                      style: TextStyle(
                        fontSize: 12,
                        color: _isRunning ? Colors.green : Colors.red,
                        letterSpacing: 2,
                      ),
                    ),
                  ],
                ),
              ),
              
              const SizedBox(height: 20),
              
              // Информация
              Container(
                padding: const EdgeInsets.all(16),
                decoration: BoxDecoration(
                  border: Border.all(color: Colors.white12),
                ),
                child: Column(
                  children: [
                    _InfoRow(label: 'ЛОКАЛЬНЫЙ IP', value: _localIp),
                    const Divider(color: Colors.white12),
                    _InfoRow(label: 'ПУБЛИЧНЫЙ IP', value: _publicIp),
                    const Divider(color: Colors.white12),
                    _InfoRow(label: 'DDNS АДРЕС', value: 'krot-server.duckdns.org'),
                    const Divider(color: Colors.white12),
                    _InfoRow(label: 'ПОРТ', value: _portController.text),
                  ],
                ),
              ),
              
              const SizedBox(height: 20),
              
              // Управление
              Row(
                children: [
                  Expanded(
                    child: ElevatedButton(
                      onPressed: _isRunning ? null : _startServer,
                      style: ElevatedButton.styleFrom(
                        backgroundColor: _isRunning ? Colors.grey[800] : Colors.green[800],
                        foregroundColor: Colors.white,
                        padding: const EdgeInsets.symmetric(vertical: 14),
                      ),
                      child: const Text('ЗАПУСТИТЬ', style: TextStyle(letterSpacing: 2)),
                    ),
                  ),
                  const SizedBox(width: 16),
                  Expanded(
                    child: ElevatedButton(
                      onPressed: _isRunning ? _stopServer : null,
                      style: ElevatedButton.styleFrom(
                        backgroundColor: _isRunning ? Colors.red[800] : Colors.grey[800],
                        foregroundColor: Colors.white,
                        padding: const EdgeInsets.symmetric(vertical: 14),
                      ),
                      child: const Text('ОСТАНОВИТЬ', style: TextStyle(letterSpacing: 2)),
                    ),
                  ),
                ],
              ),
              
              const SizedBox(height: 20),
              
              // Логи
              Expanded(
                child: Container(
                  decoration: BoxDecoration(
                    border: Border.all(color: Colors.white12),
                  ),
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Container(
                        padding: const EdgeInsets.all(12),
                        child: Text(
                          'КОНСОЛЬ',
                          style: TextStyle(fontSize: 11, color: Colors.grey[600], letterSpacing: 2),
                        ),
                      ),
                      const Divider(color: Colors.white12),
                      Expanded(
                        child: ListView.builder(
                          reverse: true,
                          padding: const EdgeInsets.all(12),
                          itemCount: _logs.length,
                          itemBuilder: (context, index) {
                            final log = _logs[index];
                            Color textColor = Colors.grey[400]!;
                            if (log.contains('✅')) textColor = Colors.green[400]!;
                            if (log.contains('❌')) textColor = Colors.red[400]!;
                            if (log.contains('📍') || log.contains('💡')) textColor = Colors.blue[400]!;
                            
                            return Padding(
                              padding: const EdgeInsets.symmetric(vertical: 2),
                              child: Text(
                                log,
                                style: TextStyle(fontSize: 11, fontFamily: 'monospace', color: textColor),
                              ),
                            );
                          },
                        ),
                      ),
                    ],
                  ),
                ),
              ),
            ],
          ),
        ),
      ),
    );
  }
}

class _InfoRow extends StatelessWidget {
  final String label;
  final String value;

  const _InfoRow({required this.label, required this.value});

  @override
  Widget build(BuildContext context) {
    return Padding(
      padding: const EdgeInsets.symmetric(vertical: 8),
      child: Row(
        children: [
          Text(
            label,
            style: TextStyle(fontSize: 11, color: Colors.grey[600], letterSpacing: 1),
          ),
          const Spacer(),
          Text(
            value,
            style: const TextStyle(fontSize: 12, color: Colors.white, fontFamily: 'monospace'),
          ),
        ],
      ),
    );
  }
}