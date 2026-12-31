using ConsultaProcessor;

var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory
});
builder.Services.AddSingleton<IFornecedorClient, FornecedorSimulado>();
builder.Services.AddSingleton<WebhookSender>();
builder.Services.AddHostedService<ConsultaWorker>();
builder.Build().Run();
