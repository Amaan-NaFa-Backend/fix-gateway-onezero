// using StackExchange.Redis;
// using Newtonsoft.Json;
// using System;
// using System.Threading;
// using System.Threading.Tasks;
// using Jetfyx.FixGateway.Models; // Needed for JetFyxOrderRequest
// using Microsoft.Extensions.Configuration;

// namespace Jetfyx.FixGateway.Messaging
// {
//     public class OrderListener
//     {
//         private readonly string _redisConnectionString;
//         private readonly FixApplication _fixApp;

//         public OrderListener(IConfiguration config, FixApplication fixApp)
//         {
//             _redisConnectionString = "localhost,password=JetFyx2026,abortConnect=false";
//             _fixApp = fixApp;
//         }

//         public void StartListening(CancellationToken token)
//         {
//             Task.Run(async () => await ListenLoop(token), token);
//         }

//         private async Task ListenLoop(CancellationToken token)
//         {
//             Console.WriteLine($"[ORDER LISTENER] Listening for orders on Redis list: 'trade_requests'");

//             try
//             {
//                 var redis = await ConnectionMultiplexer.ConnectAsync(_redisConnectionString);
//                 var db = redis.GetDatabase();

//                 while (!token.IsCancellationRequested)
//                 {
//                     // 1. POP ORDER FROM REDIS
//                     var result = await db.ListRightPopAsync("trade_requests");

//                     if (!result.IsNull)
//                     {
//                         // 2. DESERIALIZE
//                         try 
//                         {
//                             var req = JsonConvert.DeserializeObject<JetFyxOrderRequest>(result.ToString());
//                             if (req != null)
//                             {
//                                 Console.WriteLine($"[REDIS] Received: {req.RequestType} {req.Side} {req.Symbol}");
//                                 // 3. ROUTE TO FIX ENGINE (handles New, ModifySLTP, Cancel)
//                                 _fixApp.ProcessOrderRequest(req);
//                             }
//                         }
//                         catch(Exception ex) 
//                         { 
//                             Console.WriteLine($"[ERROR] Bad JSON: {ex.Message}"); 
//                         }
//                     }
//                     else
//                     {
//                         // No orders? Wait 50ms
//                         await Task.Delay(50, token);
//                     }
//                 }
//             }
//             catch (Exception ex)
//             {
//                 Console.WriteLine($"[LISTENER ERROR] {ex.Message}");
//             }
//         }
//     }
// }




using StackExchange.Redis;
using Newtonsoft.Json;
using System;
using System.Threading;
using System.Threading.Tasks;
using Jetfyx.FixGateway.Models; 
using Microsoft.Extensions.Configuration;

namespace Jetfyx.FixGateway.Messaging
{
    public class OrderListener
    {
        private readonly string _redisConnectionString;
        private readonly FixApplication _fixApp;
        
        // Retry configuration
        private const int MaxRetryAttempts = 10;
        private const int InitialRetryDelayMs = 1000;  // 1 second
        private const int MaxRetryDelayMs = 60000;     // 60 seconds max backoff
        private const double BackoffMultiplier = 2.0;
        
        // Connection state
        private ConnectionMultiplexer? _redis;
        private IDatabase? _db;
        private bool _isConnected = false;

        public OrderListener(IConfiguration config, FixApplication fixApp)
        {
            _redisConnectionString = "localhost,password=JetFyx2026,abortConnect=false,connectTimeout=5000,syncTimeout=5000";
            _fixApp = fixApp;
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
                    // Attempt to connect if not connected
                    if (!_isConnected || _redis == null || !_redis.IsConnected)
                    {
                        await ConnectWithRetryAsync(token);
                    }
                    
                    // Reset failure counter on successful connection
                    consecutiveFailures = 0;
                    
                    // Run the main processing loop
                    await ProcessOrdersLoop(token);
                }
                catch (OperationCanceledException)
                {
                    // Graceful shutdown requested
                    Console.WriteLine("[ORDER LISTENER] Shutdown requested, stopping...");
                    break;
                }
                catch (RedisConnectionException ex)
                {
                    consecutiveFailures++;
                    _isConnected = false;
                    
                    int delay = CalculateBackoffDelay(consecutiveFailures);
                    Console.ForegroundColor = ConsoleColor.Red;
                    Console.WriteLine($"[REDIS ERROR] Connection lost: {ex.Message}");
                    Console.WriteLine($"[REDIS RETRY] Attempt {consecutiveFailures}/{MaxRetryAttempts} - Waiting {delay/1000}s before reconnect...");
                    Console.ResetColor();
                    
                    if (consecutiveFailures >= MaxRetryAttempts)
                    {
                        Console.WriteLine("[REDIS FATAL] Max retries exceeded. Listener entering recovery mode...");
                        consecutiveFailures = MaxRetryAttempts / 2; // Reduce but keep trying
                    }
                    
                    await SafeDelay(delay, token);
                }
                catch (RedisTimeoutException ex)
                {
                    consecutiveFailures++;
                    Console.ForegroundColor = ConsoleColor.Yellow;
                    Console.WriteLine($"[REDIS TIMEOUT] Operation timed out: {ex.Message}");
                    Console.ResetColor();
                    
                    await SafeDelay(CalculateBackoffDelay(consecutiveFailures), token);
                }
                catch (Exception ex)
                {
                    consecutiveFailures++;
                    Console.ForegroundColor = ConsoleColor.Red;
                    Console.WriteLine($"[LISTENER ERROR] Unexpected error: {ex.GetType().Name} - {ex.Message}");
                    Console.ResetColor();
                    
                    await SafeDelay(CalculateBackoffDelay(consecutiveFailures), token);
                }
            }
            
            // Cleanup on exit
            await CleanupConnectionAsync();
        }

        /// <summary>
        /// Connect to Redis with exponential backoff retry
        /// </summary>
        private async Task ConnectWithRetryAsync(CancellationToken token)
        {
            int attempt = 0;
            
            while (!token.IsCancellationRequested)
            {
                attempt++;
                Console.WriteLine($"[ORDER LISTENER] Connecting to Redis (attempt {attempt})...");
                
                try
                {
                    // Dispose old connection if exists
                    if (_redis != null)
                    {
                        await _redis.CloseAsync();
                        _redis.Dispose();
                    }
                    
                    _redis = await ConnectionMultiplexer.ConnectAsync(_redisConnectionString);
                    _db = _redis.GetDatabase();
                    _isConnected = true;
                    
                    // Subscribe to connection events for monitoring
                    _redis.ConnectionFailed += (sender, args) =>
                    {
                        Console.WriteLine($"[REDIS EVENT] Connection failed: {args.Exception?.Message}");
                        _isConnected = false;
                    };
                    
                    _redis.ConnectionRestored += (sender, args) =>
                    {
                        Console.WriteLine("[REDIS EVENT] Connection restored");
                        _isConnected = true;
                    };
                    
                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine($"[ORDER LISTENER] ✓ Connected & Waiting on 'trade_requests'...");
                    Console.ResetColor();
                    return;
                }
                catch (RedisConnectionException ex)
                {
                    int delay = CalculateBackoffDelay(attempt);
                    Console.WriteLine($"[REDIS CONNECT] Failed: {ex.Message}. Retrying in {delay/1000}s...");
                    await SafeDelay(delay, token);
                }
            }
        }

        /// <summary>
        /// Main order processing loop - throws on connection issues for outer retry
        /// </summary>
        private async Task ProcessOrdersLoop(CancellationToken token)
        {
            while (!token.IsCancellationRequested && _isConnected && _db != null)
            {
                try
                {
                    // 1. POP ORDER from Redis queue
                    var result = await _db.ListRightPopAsync("trade_requests");

                    if (!result.IsNull)
                    {
                        await ProcessSingleOrder(result.ToString());
                    }
                    else
                    {
                        // No orders in queue, wait before next poll
                        await Task.Delay(50, token);
                    }
                }
                catch (RedisConnectionException)
                {
                    // Rethrow connection issues to trigger reconnect
                    throw;
                }
                catch (RedisTimeoutException)
                {
                    // Rethrow timeout issues to trigger backoff
                    throw;
                }
            }
        }

        /// <summary>
        /// Process a single order with isolated error handling
        /// </summary>
        private async Task ProcessSingleOrder(string json)
        {
            try
            {
                Console.WriteLine($"[REDIS RAW] {json}");
                
                var req = JsonConvert.DeserializeObject<JetFyxOrderRequest>(json);
                if (req != null)
                {
                    Console.WriteLine($"[ROUTER] Routing Request: {req.RequestType} | SL:{req.StopLoss} | TP:{req.TakeProfit}");
                    
                    // Process the order - wrap in try-catch to prevent one bad order from killing the listener
                    try
                    {
                        _fixApp.ProcessOrderRequest(req);
                    }
                    catch (Exception orderEx)
                    {
                        Console.ForegroundColor = ConsoleColor.Red;
                        Console.WriteLine($"[ORDER ERROR] Failed to process order {req.ClOrdID}: {orderEx.Message}");
                        Console.ResetColor();
                        // Order processing failed but don't crash the listener
                    }
                }
                else
                {
                    Console.WriteLine("[WARN] Deserialized order was null");
                }
            }
            catch (JsonException ex)
            {
                Console.ForegroundColor = ConsoleColor.Yellow;
                Console.WriteLine($"[JSON ERROR] Invalid order format: {ex.Message}");
                Console.WriteLine($"[JSON ERROR] Raw data: {json.Substring(0, Math.Min(200, json.Length))}...");
                Console.ResetColor();
                // Bad JSON - log and continue, don't crash
            }
            
            await Task.CompletedTask;
        }

        /// <summary>
        /// Calculate exponential backoff delay with jitter
        /// </summary>
        private int CalculateBackoffDelay(int attemptNumber)
        {
            // Exponential backoff: 1s, 2s, 4s, 8s, 16s, 32s, capped at 60s
            double delay = InitialRetryDelayMs * Math.Pow(BackoffMultiplier, attemptNumber - 1);
            
            // Add jitter (±10%) to prevent thundering herd
            var jitter = new Random().NextDouble() * 0.2 - 0.1;
            delay *= (1 + jitter);
            
            return (int)Math.Min(delay, MaxRetryDelayMs);
        }

        /// <summary>
        /// Safe delay that handles cancellation gracefully
        /// </summary>
        private async Task SafeDelay(int milliseconds, CancellationToken token)
        {
            try
            {
                await Task.Delay(milliseconds, token);
            }
            catch (OperationCanceledException)
            {
                // Shutdown requested during delay - this is fine
            }
        }

        /// <summary>
        /// Cleanup Redis connection on shutdown
        /// </summary>
        private async Task CleanupConnectionAsync()
        {
            if (_redis != null)
            {
                try
                {
                    await _redis.CloseAsync();
                    _redis.Dispose();
                    Console.WriteLine("[ORDER LISTENER] Redis connection closed.");
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[CLEANUP WARN] Error closing Redis: {ex.Message}");
                }
            }
        }
    }
}