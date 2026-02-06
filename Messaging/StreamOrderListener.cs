using StackExchange.Redis;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Jetfyx.FixGateway.Models;
using Microsoft.Extensions.Configuration;

namespace Jetfyx.FixGateway.Messaging
{
    /// <summary>
    /// Redis Streams-based order listener with consumer group support.
    /// Provides: durable ordering, at-least-once delivery, horizontal scaling,
    /// automatic retry via PEL (Pending Entries List), and idempotency.
    /// </summary>
    public class StreamOrderListener
    {
        // Stream and consumer group configuration
        private const string StreamName = "trades:requests";
        private const string ConsumerGroupName = "trade_consumers";
        private readonly string _consumerName;
        
        // Idempotency cache configuration
        private const string IdempotencyKeyPrefix = "order:processed:";
        private static readonly TimeSpan IdempotencyTTL = TimeSpan.FromHours(24);
        
        // Retry configuration
        private const int MaxRetryAttempts = 10;
        private const int InitialRetryDelayMs = 1000;
        private const int MaxRetryDelayMs = 60000;
        private const double BackoffMultiplier = 2.0;
        
        // Pending entry claim configuration
        private const int PendingCheckIntervalMs = 30000;  // Check pending every 30s
        private const int MinIdleTimeForClaimMs = 60000;   // Claim if idle > 60s
        private const int MaxPendingToClaim = 10;          // Claim up to 10 at a time
        
        // Block timeout for XREADGROUP
        private const int BlockTimeoutMs = 5000;
        private const int BatchSize = 10;
        
        private readonly string _redisConnectionString;
        private readonly FixApplication _fixApp;
        
        private ConnectionMultiplexer? _redis;
        private IDatabase? _db;
        private bool _isConnected = false;
        private DateTime _lastPendingCheck = DateTime.MinValue;

        public StreamOrderListener(IConfiguration config, FixApplication fixApp)
        {
            _redisConnectionString = "localhost,password=JetFyx2026,abortConnect=false,connectTimeout=5000,syncTimeout=5000";
            _fixApp = fixApp;
            
            // Unique consumer name (hostname + process ID for horizontal scaling)
            _consumerName = $"{Environment.MachineName}_{Environment.ProcessId}";
        }

        public void StartListening(CancellationToken token)
        {
            Task.Run(async () => await ListenLoopWithRetry(token), token);
        }

        /// <summary>
        /// Main loop with automatic reconnection and exponential backoff
        /// </summary>
        private async Task ListenLoopWithRetry(CancellationToken token)
        {
            int consecutiveFailures = 0;
            
            while (!token.IsCancellationRequested)
            {
                try
                {
                    if (!_isConnected || _redis == null || !_redis.IsConnected)
                    {
                        await ConnectAndInitializeAsync(token);
                    }
                    
                    consecutiveFailures = 0;
                    await ProcessStreamLoop(token);
                }
                catch (OperationCanceledException)
                {
                    Console.WriteLine("[STREAM LISTENER] Shutdown requested, stopping...");
                    break;
                }
                catch (RedisConnectionException ex)
                {
                    consecutiveFailures++;
                    _isConnected = false;
                    
                    int delay = CalculateBackoffDelay(consecutiveFailures);
                    Console.ForegroundColor = ConsoleColor.Red;
                    Console.WriteLine($"[STREAM ERROR] Connection lost: {ex.Message}");
                    Console.WriteLine($"[STREAM RETRY] Attempt {consecutiveFailures}/{MaxRetryAttempts} - Waiting {delay/1000}s...");
                    Console.ResetColor();
                    
                    if (consecutiveFailures >= MaxRetryAttempts)
                    {
                        Console.WriteLine("[STREAM FATAL] Max retries exceeded. Entering recovery mode...");
                        consecutiveFailures = MaxRetryAttempts / 2;
                    }
                    
                    await SafeDelay(delay, token);
                }
                catch (RedisTimeoutException ex)
                {
                    consecutiveFailures++;
                    Console.ForegroundColor = ConsoleColor.Yellow;
                    Console.WriteLine($"[STREAM TIMEOUT] {ex.Message}");
                    Console.ResetColor();
                    
                    await SafeDelay(CalculateBackoffDelay(consecutiveFailures), token);
                }
                catch (Exception ex)
                {
                    consecutiveFailures++;
                    Console.ForegroundColor = ConsoleColor.Red;
                    Console.WriteLine($"[STREAM ERROR] {ex.GetType().Name}: {ex.Message}");
                    Console.ResetColor();
                    
                    await SafeDelay(CalculateBackoffDelay(consecutiveFailures), token);
                }
            }
            
            await CleanupConnectionAsync();
        }

        /// <summary>
        /// Connect to Redis and initialize stream/consumer group
        /// </summary>
        private async Task ConnectAndInitializeAsync(CancellationToken token)
        {
            int attempt = 0;
            
            while (!token.IsCancellationRequested)
            {
                attempt++;
                Console.WriteLine($"[STREAM LISTENER] Connecting to Redis (attempt {attempt})...");
                
                try
                {
                    if (_redis != null)
                    {
                        await _redis.CloseAsync();
                        _redis.Dispose();
                    }
                    
                    _redis = await ConnectionMultiplexer.ConnectAsync(_redisConnectionString);
                    _db = _redis.GetDatabase();
                    
                    // Create consumer group if it doesn't exist
                    await EnsureConsumerGroupExistsAsync();
                    
                    _isConnected = true;
                    
                    _redis.ConnectionFailed += (sender, args) =>
                    {
                        Console.WriteLine($"[STREAM EVENT] Connection failed: {args.Exception?.Message}");
                        _isConnected = false;
                    };
                    
                    _redis.ConnectionRestored += (sender, args) =>
                    {
                        Console.WriteLine("[STREAM EVENT] Connection restored");
                        _isConnected = true;
                    };
                    
                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine($"[STREAM LISTENER] ✓ Connected to stream '{StreamName}' as '{_consumerName}'");
                    Console.ResetColor();
                    return;
                }
                catch (RedisConnectionException ex)
                {
                    int delay = CalculateBackoffDelay(attempt);
                    Console.WriteLine($"[STREAM CONNECT] Failed: {ex.Message}. Retrying in {delay/1000}s...");
                    await SafeDelay(delay, token);
                }
            }
        }

        /// <summary>
        /// Ensure the consumer group exists, creating stream if needed
        /// </summary>
        private async Task EnsureConsumerGroupExistsAsync()
        {
            if (_db == null) return;
            
            try
            {
                // Try to create the consumer group
                // MKSTREAM creates the stream if it doesn't exist
                // "0" means read from the beginning; use "$" for new messages only
                await _db.StreamCreateConsumerGroupAsync(
                    StreamName, 
                    ConsumerGroupName, 
                    "0",  // Start from beginning to catch any missed messages
                    createStream: true
                );
                Console.WriteLine($"[STREAM] Created consumer group '{ConsumerGroupName}' on '{StreamName}'");
            }
            catch (RedisServerException ex) when (ex.Message.Contains("BUSYGROUP"))
            {
                // Group already exists - this is fine
                Console.WriteLine($"[STREAM] Consumer group '{ConsumerGroupName}' already exists");
            }
        }

        /// <summary>
        /// Main stream processing loop using XREADGROUP
        /// </summary>
        private async Task ProcessStreamLoop(CancellationToken token)
        {
            while (!token.IsCancellationRequested && _isConnected && _db != null)
            {
                // Periodically check for and claim pending entries from dead consumers
                await CheckAndClaimPendingEntriesAsync();
                
                try
                {
                    // XREADGROUP: Read new messages for this consumer
                    // ">" means only new messages not yet delivered to any consumer in the group
                    var entries = await _db.StreamReadGroupAsync(
                        StreamName,
                        ConsumerGroupName,
                        _consumerName,
                        ">",  // Only new messages
                        count: BatchSize,
                        noAck: false  // We'll manually ACK after processing
                    );

                    if (entries != null && entries.Length > 0)
                    {
                        foreach (var entry in entries)
                        {
                            await ProcessStreamEntryAsync(entry);
                        }
                    }
                    else
                    {
                        // No new messages, brief pause before next poll
                        await Task.Delay(50, token);
                    }
                }
                catch (RedisConnectionException)
                {
                    throw; // Rethrow for reconnection
                }
                catch (RedisTimeoutException)
                {
                    throw; // Rethrow for backoff
                }
            }
        }

        /// <summary>
        /// Process a single stream entry with idempotency check
        /// </summary>
        private async Task ProcessStreamEntryAsync(StreamEntry entry)
        {
            if (_db == null) return;
            
            string messageId = entry.Id.ToString();
            string? json = null;
            string? clOrdId = null;
            
            try
            {
                // Extract the order JSON from stream entry
                // Expected format: XADD trades:requests * order "{json}"
                var orderField = entry.Values.FirstOrDefault(v => v.Name == "order");
                if (orderField.Value.IsNullOrEmpty)
                {
                    // Try alternate field names
                    orderField = entry.Values.FirstOrDefault(v => v.Name == "data" || v.Name == "payload");
                }
                
                if (orderField.Value.IsNullOrEmpty)
                {
                    Console.ForegroundColor = ConsoleColor.Yellow;
                    Console.WriteLine($"[STREAM WARN] Entry {messageId} has no 'order' field. Fields: {string.Join(", ", entry.Values.Select(v => v.Name))}");
                    Console.ResetColor();
                    
                    // ACK and skip malformed entries
                    await _db.StreamAcknowledgeAsync(StreamName, ConsumerGroupName, messageId);
                    return;
                }
                
                json = orderField.Value.ToString();
                Console.WriteLine($"[STREAM RAW] ID={messageId} | {json}");

                // ================================================================
                // ROUTE NON-ORDER REQUESTS (Positions, Collateral)
                // ================================================================
                var jsonObj = JObject.Parse(json);
                string requestType = jsonObj.Value<string>("RequestType") ?? "New";

                if (requestType.Equals("POSITIONS", StringComparison.OrdinalIgnoreCase))
                {
                    string account = jsonObj.Value<string>("Account") ?? "";
                    Console.WriteLine($"[STREAM ROUTER] Routing POSITIONS request for Account={account}");
                    _fixApp.SendRequestForPositions(account);
                    await _db.StreamAcknowledgeAsync(StreamName, ConsumerGroupName, messageId);
                    return;
                }

                if (requestType.Equals("COLLATERAL", StringComparison.OrdinalIgnoreCase))
                {
                    string account = jsonObj.Value<string>("Account") ?? "";
                    Console.WriteLine($"[STREAM ROUTER] Routing COLLATERAL request for Account={account}");
                    _fixApp.SendCollateralInquiry(account);
                    await _db.StreamAcknowledgeAsync(StreamName, ConsumerGroupName, messageId);
                    return;
                }

                // Deserialize the order
                var req = JsonConvert.DeserializeObject<JetFyxOrderRequest>(json);
                if (req == null)
                {
                    Console.WriteLine($"[STREAM WARN] Null order at {messageId}");
                    await _db.StreamAcknowledgeAsync(StreamName, ConsumerGroupName, messageId);
                    return;
                }
                
                clOrdId = req.ClOrdID;
                
                // ================================================================
                // IDEMPOTENCY CHECK: Skip if already processed
                // ================================================================
                string idempotencyKey = $"{IdempotencyKeyPrefix}{clOrdId}";
                bool alreadyProcessed = await _db.StringGetAsync(idempotencyKey) != RedisValue.Null;
                
                if (alreadyProcessed)
                {
                    Console.ForegroundColor = ConsoleColor.Cyan;
                    Console.WriteLine($"[IDEMPOTENCY] Order {clOrdId} already processed, skipping (ID={messageId})");
                    Console.ResetColor();
                    
                    // ACK without reprocessing
                    await _db.StreamAcknowledgeAsync(StreamName, ConsumerGroupName, messageId);
                    return;
                }
                
                // ================================================================
                // PROCESS THE ORDER
                // ================================================================
                Console.WriteLine($"[STREAM ROUTER] Processing: {req.RequestType} | {req.Symbol} | ID={clOrdId}");
                
                try
                {
                    _fixApp.ProcessOrderRequest(req);
                    
                    // Mark as processed in idempotency cache (with TTL)
                    await _db.StringSetAsync(idempotencyKey, DateTime.UtcNow.ToString("O"), IdempotencyTTL);
                    
                    // SUCCESS: Acknowledge the message (removes from PEL)
                    await _db.StreamAcknowledgeAsync(StreamName, ConsumerGroupName, messageId);
                    
                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine($"[STREAM ACK] ✓ Order {clOrdId} processed and acknowledged");
                    Console.ResetColor();
                }
                catch (Exception orderEx)
                {
                    // Order processing failed - DO NOT ACK
                    // Message stays in PEL for retry/claim
                    Console.ForegroundColor = ConsoleColor.Red;
                    Console.WriteLine($"[STREAM ERROR] Order {clOrdId} failed: {orderEx.Message}");
                    Console.WriteLine($"[STREAM PEL] Message {messageId} will be retried");
                    Console.ResetColor();
                    
                    // Don't ACK - let it stay in PEL for retry
                }
            }
            catch (JsonException ex)
            {
                Console.ForegroundColor = ConsoleColor.Yellow;
                Console.WriteLine($"[STREAM JSON ERROR] {ex.Message}");
                Console.WriteLine($"[STREAM JSON ERROR] Data: {json?.Substring(0, Math.Min(200, json?.Length ?? 0))}...");
                Console.ResetColor();
                
                // ACK bad JSON to prevent infinite retry
                await _db.StreamAcknowledgeAsync(StreamName, ConsumerGroupName, messageId);
            }
        }

        /// <summary>
        /// Check for and claim pending entries from dead/slow consumers
        /// Uses XPENDING and XCLAIM for recovery
        /// </summary>
        private async Task CheckAndClaimPendingEntriesAsync()
        {
            if (_db == null) return;
            
            // Only check periodically
            if ((DateTime.UtcNow - _lastPendingCheck).TotalMilliseconds < PendingCheckIntervalMs)
                return;
            
            _lastPendingCheck = DateTime.UtcNow;
            
            try
            {
                // Get summary of pending entries
                var pendingInfo = await _db.StreamPendingAsync(StreamName, ConsumerGroupName);
                
                if (pendingInfo.PendingMessageCount == 0)
                    return;
                
                Console.ForegroundColor = ConsoleColor.Yellow;
                Console.WriteLine($"[STREAM PEL] {pendingInfo.PendingMessageCount} pending entries in group");
                Console.ResetColor();
                
                // Get detailed list of pending entries
                var pendingMessages = await _db.StreamPendingMessagesAsync(
                    StreamName,
                    ConsumerGroupName,
                    MaxPendingToClaim,
                    RedisValue.Null,  // Any consumer
                    "-",              // From start
                    "+"               // To end
                );
                
                foreach (var pending in pendingMessages)
                {
                    // Only claim if idle for long enough (consumer might be dead)
                    if (pending.IdleTimeInMilliseconds >= MinIdleTimeForClaimMs)
                    {
                        Console.WriteLine($"[STREAM CLAIM] Claiming {pending.MessageId} (idle {pending.IdleTimeInMilliseconds}ms, delivered {pending.DeliveryCount}x)");
                        
                        try
                        {
                            // XCLAIM: Take ownership of the message
                            var claimed = await _db.StreamClaimAsync(
                                StreamName,
                                ConsumerGroupName,
                                _consumerName,
                                MinIdleTimeForClaimMs,
                                new RedisValue[] { pending.MessageId.ToString() }
                            );
                            
                            // Process claimed messages
                            foreach (var entry in claimed)
                            {
                                await ProcessStreamEntryAsync(entry);
                            }
                        }
                        catch (Exception claimEx)
                        {
                            Console.WriteLine($"[STREAM CLAIM ERROR] {claimEx.Message}");
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[STREAM PEL ERROR] {ex.Message}");
            }
        }

        /// <summary>
        /// Get stream statistics for monitoring
        /// </summary>
        public async Task<StreamStats?> GetStreamStatsAsync()
        {
            if (_db == null) return null;
            
            try
            {
                var info = await _db.StreamInfoAsync(StreamName);
                var pending = await _db.StreamPendingAsync(StreamName, ConsumerGroupName);
                
                return new StreamStats
                {
                    StreamLength = info.Length,
                    FirstEntryId = info.FirstEntry.Id.ToString(),
                    LastEntryId = info.LastEntry.Id.ToString(),
                    ConsumerGroupName = ConsumerGroupName,
                    PendingCount = pending.PendingMessageCount,
                    ConsumerCount = pending.Consumers.Length
                };
            }
            catch
            {
                return null;
            }
        }

        private int CalculateBackoffDelay(int attemptNumber)
        {
            double delay = InitialRetryDelayMs * Math.Pow(BackoffMultiplier, attemptNumber - 1);
            var jitter = new Random().NextDouble() * 0.2 - 0.1;
            delay *= (1 + jitter);
            return (int)Math.Min(delay, MaxRetryDelayMs);
        }

        private async Task SafeDelay(int milliseconds, CancellationToken token)
        {
            try
            {
                await Task.Delay(milliseconds, token);
            }
            catch (OperationCanceledException)
            {
                // Shutdown requested during delay
            }
        }

        private async Task CleanupConnectionAsync()
        {
            if (_redis != null)
            {
                try
                {
                    await _redis.CloseAsync();
                    _redis.Dispose();
                    Console.WriteLine("[STREAM LISTENER] Redis connection closed.");
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[STREAM CLEANUP WARN] {ex.Message}");
                }
            }
        }
    }

    /// <summary>
    /// Stream statistics for monitoring
    /// </summary>
    public class StreamStats
    {
        public long StreamLength { get; set; }
        public string FirstEntryId { get; set; } = "";
        public string LastEntryId { get; set; } = "";
        public string ConsumerGroupName { get; set; } = "";
        public long PendingCount { get; set; }
        public int ConsumerCount { get; set; }
    }
}
