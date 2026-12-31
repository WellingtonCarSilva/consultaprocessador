using System.Text.Json;

var app = WebApplication.CreateBuilder(args).Build();
app.MapPost("/webhook", (JsonElement corpo) =>
{
    app.Logger.LogInformation("Webhook recebido: {Corpo}", corpo.GetRawText());
    return Results.Ok();
});
app.Run("http://localhost:5080");
