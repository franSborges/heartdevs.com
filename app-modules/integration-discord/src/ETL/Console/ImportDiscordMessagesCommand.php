<?php

declare(strict_types=1);

namespace He4rt\IntegrationDiscord\ETL\Console;

use He4rt\Identity\Tenant\Models\Tenant;
use He4rt\IntegrationDiscord\ETL\Jobs\ProcessDiscordChunkJob;
use Illuminate\Console\Command;

use function Laravel\Prompts\error;
use function Laravel\Prompts\info;

class ImportDiscordMessagesCommand extends Command
{
    protected $signature = 'discord:import-messages
                            {path : Caminho da pasta discord-dump}
                            {--channels= : Lista de nomes (ou substrings) de canais separados por virgula}
                            {--chunks= : Maximo de chunks por canal}
                            {--sync : Processa inline sem enfileirar (debug)}';

    protected $description = 'Enfileira jobs (1 por chunk) para importar mensagens Discord de um dump completo';

    public function handle(): int
    {
        $tenant = Tenant::query()->where('slug', 'he4rt')->first();

        if (!$tenant) {
            $tenant = Tenant::factory()->create([
                'slug' => 'he4rt',
                'name' => 'He4rt Developers',
            ]);
        }

        $basePath = $this->argument('path');

        if (!is_dir($basePath)) {
            error('Diretorio nao encontrado: '.$basePath);

            return self::FAILURE;
        }

        $channelMap = $this->loadChannelMap($basePath);
        $tenantId = $tenant->getKey();

        $channelDirs = $this->filterChannels(
            $this->getChannelDirectories($basePath),
            $this->option('channels'),
        );

        if ($channelDirs === []) {
            error('Nenhum diretorio de canal encontrado.');

            return self::FAILURE;
        }

        $chunksPerChannel = $this->option('chunks') !== null
            ? (int) $this->option('chunks')
            : null;

        $sync = (bool) $this->option('sync');
        $dispatched = 0;

        foreach ($channelDirs as $channelDir) {
            $channelName = basename($channelDir);
            $chunks = glob($channelDir.'/chunk_*.json') ?: [];
            sort($chunks);

            if ($chunksPerChannel !== null) {
                $chunks = array_slice($chunks, 0, $chunksPerChannel);
            }

            foreach ($chunks as $chunkFile) {
                $job = new ProcessDiscordChunkJob(
                    chunkFile: $chunkFile,
                    tenantId: $tenantId,
                    channelMap: $channelMap,
                    channelName: $channelName,
                );

                $sync ? dispatch_sync($job) : dispatch($job);
                $dispatched++;
            }
        }

        info(sprintf(
            '%s %d chunk jobs em %d canais (tenant: %s, queue: discord-import).',
            $sync ? 'Processados' : 'Enfileirados',
            $dispatched,
            count($channelDirs),
            $tenant->name,
        ));

        if (!$sync) {
            info('Acompanhe o progresso no Horizon: /horizon');
        }

        return self::SUCCESS;
    }

    /**
     * @return array<string, string>
     */
    private function loadChannelMap(string $basePath): array
    {
        $channelsFile = $basePath.'/channels.json';
        if (!file_exists($channelsFile)) {
            return [];
        }

        $payload = json_decode(file_get_contents($channelsFile), true);
        $channels = is_array($payload) ? ($payload['channels'] ?? $payload) : [];
        $map = [];

        foreach ($channels as $channel) {
            if (!is_array($channel) || !isset($channel['id'])) {
                continue;
            }

            $map[(string) $channel['id']] = $channel['name'] ?? (string) $channel['id'];
        }

        return $map;
    }

    /**
     * @param  list<string>  $channelDirs
     * @return list<string>
     */
    private function filterChannels(array $channelDirs, ?string $filter): array
    {
        if ($filter === null || mb_trim($filter) === '') {
            return $channelDirs;
        }

        $needles = array_values(array_filter(array_map(trim(...), explode(',', $filter))));

        if ($needles === []) {
            return $channelDirs;
        }

        return array_values(array_filter(
            $channelDirs,
            static function (string $dir) use ($needles): bool {
                $name = basename($dir);
                foreach ($needles as $needle) {
                    if (str_contains($name, $needle)) {
                        return true;
                    }
                }

                return false;
            },
        ));
    }

    /**
     * @return list<string>
     */
    private function getChannelDirectories(string $basePath): array
    {
        $dirs = [];

        foreach (scandir($basePath) as $entry) {
            if ($entry === '.' || $entry === '..') {
                continue;
            }

            $fullPath = $basePath.'/'.$entry;
            if (is_dir($fullPath) && file_exists($fullPath.'/_resume.json')) {
                $dirs[] = $fullPath;
            }
        }

        sort($dirs);

        return $dirs;
    }
}
