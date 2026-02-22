using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;


// Запускаем сервер
var listener = new TcpListener(IPAddress.Any, 8888);

// Простой словарь для переводов
var words = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
{
    ["red"] = "красный",
    ["blue"] = "синий",
    ["green"] = "зеленый"
};

try
{
    listener.Start();
    Console.WriteLine("Сервер запущен на порту 8888");
    Console.WriteLine("Ожидание подключений...\n");

    // Бесконечно принимаем клиентов
    while (true)
    {
        // получаем подключение в виде TcpClient
        var client = await listener.AcceptTcpClientAsync();
        // Не блокируем поток - обрабатываем каждого клиента асинхронно
        _ = Task.Run(() =>  HandleClientAsync(client));
    }
}
finally
{
    listener.Stop();
}

// Обработка одного клиента
async Task HandleClientAsync(TcpClient client)
{
    try
    {
        var stream = client.GetStream();
        Pipe pipe = new Pipe();

        Console.WriteLine($"[+] Клиент подключился: {client.Client.RemoteEndPoint}");

        // Запускаем две задачи параллельно:
        // 1. Чтение данных из сокета в Pipe
        // 2. Обработка данных из Pipe
        var readTask = ReadFromSocketAsync(stream, pipe.Writer);
        var processTask = ProcessMessagesAsync(pipe.Reader, stream);

        await Task.WhenAny(readTask, processTask);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[-] Ошибка: {ex.Message}");
    }
    finally
    {
        client.Close();
        Console.WriteLine($"[-] Клиент отключился: {client.Client}");
    }
}

// Чтение данных из сокета в Pipe
async Task ReadFromSocketAsync(NetworkStream stream, PipeWriter writer)
{
    try
    {
        while (true)
        {
            // Выделяем память в Pipe (без аллокаций!)
            Memory<byte> memory = writer.GetMemory(4096);

            // Читаем данные из сокета прямо в эту память
            int bytesRead = await stream.ReadAsync(memory);

            if (bytesRead == 0) break; // Клиент закрыл соединение

            // Сообщаем, сколько байт записано
            writer.Advance(bytesRead);

            // Отправляем данные на обработку
            await writer.FlushAsync();
        }
    }
    finally
    {
        await writer.CompleteAsync();
    }
}

// Обработка сообщений из Pipe
async Task ProcessMessagesAsync(PipeReader reader, NetworkStream stream)
{
    try
    {
        while (true)
        {
            // Ждем данные
            ReadResult result = await reader.ReadAsync();
            var buffer = result.Buffer;

            // Ищем все сообщения в буфере (до символа \n)
            while (TryReadLine(ref buffer, out string line))
            {
                // Обрабатываем сообщение
                if (line == "END")
                {
                    return;
                }

                // Ищем перевод
                string translation = words.TryGetValue(line, out var trans)
                    ? trans
                    : "не найдено";

                Console.WriteLine($"Запрос: {line} -> Ответ: {translation}");

                // Отправляем ответ
                byte[] response = Encoding.UTF8.GetBytes(translation + "\n");
                await stream.WriteAsync(response);
            }

            // Сообщаем, сколько данных обработано
            reader.AdvanceTo(buffer.Start, buffer.End);

            if (result.IsCompleted) break;
        }
    }
    finally
    {
        await reader.CompleteAsync();
    }
}

// Простой парсер строк до разделителя \n
bool TryReadLine(ref ReadOnlySequence<byte> buffer, out string line)
{
    line = null;

    // Ищем \n в буфере
    var position = buffer.PositionOf((byte)'\n');
    if (position == null) return false;

    // Получаем строку без \n
    var lineBuffer = buffer.Slice(0, position.Value);
    line = Encoding.UTF8.GetString(lineBuffer.ToArray());

    // Обрезаем обработанные данные (включая \n)
    buffer = buffer.Slice(buffer.GetPosition(1, position.Value));

    return true;
}