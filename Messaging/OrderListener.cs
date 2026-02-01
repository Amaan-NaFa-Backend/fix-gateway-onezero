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

        public OrderListener(IConfiguration config, FixApplication fixApp)
        {
            // Ensure this matches your VM's local Redis password
            _redisConnectionString = "localhost,password=JetFyx2026,abortConnect=false";
            _fixApp = fixApp;
        }

        public void StartListening(CancellationToken token)
        {
            Task.Run(async () => await ListenLoop(token), token);
        }

        private async Task ListenLoop(CancellationToken token)
        {
            Console.WriteLine($"[ORDER LISTENER] Connecting to Redis...");

            try
            {
                var redis = await ConnectionMultiplexer.ConnectAsync(_redisConnectionString);
                var db = redis.GetDatabase();

                Console.WriteLine($"[ORDER LISTENER] Connected & Waiting on 'trade_requests'...");

                while (!token.IsCancellationRequested)
                {
                    // 1. POP ORDER
                    var result = await db.ListRightPopAsync("trade_requests");

                    if (!result.IsNull)
                    {
                        // 2. DEBUG LOG - Show Raw JSON
                        string json = result.ToString();
                        Console.WriteLine($"[REDIS RAW] {json}");

                        try 
                        {
                            var req = JsonConvert.DeserializeObject<JetFyxOrderRequest>(json);
                            if (req != null)
                            {
                                Console.WriteLine($"[ROUTER] Routing Request: {req.RequestType} | SL:{req.StopLoss} | TP:{req.TakeProfit}");
                                
                                // 3. CALL APP
                                _fixApp.ProcessOrderRequest(req);
                            }
                        }
                        catch(Exception ex) 
                        { 
                            Console.WriteLine($"[ERROR] JSON Deserialize Failed: {ex.Message}"); 
                        }
                    }
                    else
                    {
                        await Task.Delay(50, token);
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[LISTENER FATAL] {ex.Message}");
            }
        }
    }
}