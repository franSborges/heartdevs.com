<?php

declare(strict_types=1);

namespace He4rt\IntegrationDiscord\ETL\Jobs;

use He4rt\IntegrationDiscord\ETL\Actions\ImportDiscordProfileAction;
use He4rt\IntegrationDiscord\ETL\DTOs\DiscordProfileDTO;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\Attributes\Timeout;
use Illuminate\Queue\Attributes\Tries;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\SerializesModels;
use Illuminate\Support\Facades\Log;
use Throwable;

#[Timeout(300)]
#[Tries(3)]
final class ProcessDiscordProfileChunkJob implements ShouldQueue
{
    use Dispatchable;
    use InteractsWithQueue;
    use Queueable;
    use SerializesModels;

    public function __construct(
        public readonly string $chunkFile,
        public readonly int $tenantId,
    ) {
        $this->onQueue('discord-profiles');
    }

    /**
     * @return list<int>
     */
    public function backoff(): array
    {
        return [10, 30, 120];
    }

    public function handle(ImportDiscordProfileAction $action): void
    {
        if (!is_file($this->chunkFile)) {
            Log::warning('discord-import profile chunk missing', ['file' => $this->chunkFile]);

            return;
        }

        $raw = json_decode((string) file_get_contents($this->chunkFile), true);
        if (!is_array($raw)) {
            Log::warning('discord-import profile chunk unreadable', ['file' => $this->chunkFile]);

            return;
        }

        foreach ($raw as $profile) {
            if (!is_array($profile)) {
                continue;
            }

            try {
                $action->handle(DiscordProfileDTO::fromDump($profile), $this->tenantId);
            } catch (Throwable $e) {
                Log::error('discord-import profile failed', [
                    'chunk' => basename($this->chunkFile),
                    'discord_id' => $profile['user']['id'] ?? null,
                    'class' => $e::class,
                    'message' => $e->getMessage(),
                ]);

                throw $e;
            }
        }
    }

    public function failed(Throwable $e): void
    {
        Log::error('discord-import profile chunk job failed permanently', [
            'chunk' => $this->chunkFile,
            'tenant_id' => $this->tenantId,
            'class' => $e::class,
            'message' => $e->getMessage(),
        ]);
    }
}
