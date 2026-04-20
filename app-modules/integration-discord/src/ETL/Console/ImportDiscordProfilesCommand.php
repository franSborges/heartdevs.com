<?php

declare(strict_types=1);

namespace He4rt\IntegrationDiscord\ETL\Console;

use He4rt\Identity\Tenant\Models\Tenant;
use He4rt\IntegrationDiscord\ETL\Jobs\ProcessDiscordProfileChunkJob;
use Illuminate\Console\Command;

use function Laravel\Prompts\error;
use function Laravel\Prompts\info;

class ImportDiscordProfilesCommand extends Command
{
    protected $signature = 'discord:import-profiles
                            {path : Caminho da pasta com profiles_chunk_*.json}
                            {--chunks= : Maximo de chunks a enfileirar}
                            {--sync : Processa inline sem enfileirar (debug)}';

    protected $description = 'Enfileira jobs (1 por chunk) para importar perfis Discord em paralelo';

    public function handle(): int
    {
        $tenant = Tenant::query()->where('slug', 'he4rt')->first();

        if (!$tenant) {
            $tenant = Tenant::factory()->create(['slug' => 'he4rt']);
        }

        $basePath = $this->argument('path');

        if (!is_dir($basePath)) {
            error('Diretorio nao encontrado: '.$basePath);

            return self::FAILURE;
        }

        $chunks = glob($basePath.'/profiles_chunk_*.json') ?: [];

        usort($chunks, static fn (string $a, string $b): int => strnatcmp(basename($a), basename($b)));

        if ($chunks === []) {
            error('Nenhum profiles_chunk_*.json encontrado em '.$basePath);

            return self::FAILURE;
        }

        $limit = $this->option('chunks') !== null ? (int) $this->option('chunks') : null;
        if ($limit !== null) {
            $chunks = array_slice($chunks, 0, $limit);
        }

        $sync = (bool) $this->option('sync');
        $tenantId = $tenant->getKey();
        $dispatched = 0;

        foreach ($chunks as $chunkFile) {
            $job = new ProcessDiscordProfileChunkJob(
                chunkFile: $chunkFile,
                tenantId: $tenantId,
            );

            $sync ? dispatch_sync($job) : dispatch($job);
            $dispatched++;
        }

        info(sprintf(
            '%s %d profile chunk jobs (tenant: %s, queue: discord-profiles).',
            $sync ? 'Processados' : 'Enfileirados',
            $dispatched,
            $tenant->name,
        ));

        if (!$sync) {
            info('Acompanhe o progresso no Horizon: /horizon');
        }

        return self::SUCCESS;
    }
}
