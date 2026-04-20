<?php

declare(strict_types=1);

namespace He4rt\IntegrationDiscord\ETL\Jobs;

use He4rt\IntegrationDiscord\ETL\Actions\ImportDiscordMessageAction;
use He4rt\IntegrationDiscord\ETL\Actions\ImportDiscordModerationEventAction;
use He4rt\IntegrationDiscord\ETL\Actions\ImportDiscordReactionsAction;
use He4rt\IntegrationDiscord\ETL\Actions\ImportDiscordVoiceLogAction;
use He4rt\IntegrationDiscord\ETL\DTOs\DiscordMessageDTO;
use He4rt\IntegrationDiscord\ETL\DTOs\DiscordMessageReactionDTO;
use He4rt\IntegrationDiscord\ETL\DTOs\DiscordModerationEventDTO;
use He4rt\IntegrationDiscord\ETL\DTOs\DiscordVoiceLogDTO;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\Attributes\Timeout;
use Illuminate\Queue\Attributes\Tries;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\SerializesModels;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;
use Throwable;

#[Timeout(300)]
#[Tries(3)]
final class ProcessDiscordChunkJob implements ShouldQueue
{
    use Dispatchable;
    use InteractsWithQueue;
    use Queueable;
    use SerializesModels;

    /**
     * @param  array<string, string>  $channelMap
     */
    public function __construct(
        public readonly string $chunkFile,
        public readonly int $tenantId,
        public readonly array $channelMap,
        public readonly string $channelName,
    ) {
        $this->onQueue('discord-import');
    }

    /**
     * @return list<int>
     */
    public function backoff(): array
    {
        return [10, 30, 120];
    }

    public function handle(
        ImportDiscordMessageAction $messageAction,
        ImportDiscordReactionsAction $reactionsAction,
        ImportDiscordVoiceLogAction $voiceAction,
        ImportDiscordModerationEventAction $moderationAction,
    ): void {
        if (!is_file($this->chunkFile)) {
            Log::warning('discord-import chunk missing', ['file' => $this->chunkFile]);

            return;
        }

        $raw = json_decode((string) file_get_contents($this->chunkFile), true);
        if (!is_array($raw)) {
            Log::warning('discord-import chunk unreadable', ['file' => $this->chunkFile]);

            return;
        }

        DB::transaction(function () use (
            $raw, $messageAction, $reactionsAction, $voiceAction,
            $moderationAction
        ): void {
            foreach ($raw as $message) {
                if (!is_array($message)) {
                    continue;
                }

                try {
                    $this->processMessage(
                        $message, $messageAction, $reactionsAction,
                        $voiceAction, $moderationAction
                    );
                } catch (Throwable $e) {
                    Log::error('discord-import message failed', [
                        'channel' => $this->channelName,
                        'chunk' => basename($this->chunkFile),
                        'message_id' => $message['id'] ?? null,
                        'class' => $e::class,
                        'message' => $e->getMessage(),
                    ]);

                    throw $e;
                }
            }
        });
    }

    public function failed(Throwable $e): void
    {
        Log::error('discord-import chunk job failed permanently', [
            'chunk' => $this->chunkFile,
            'channel' => $this->channelName,
            'tenant_id' => $this->tenantId,
            'class' => $e::class,
            'message' => $e->getMessage(),
        ]);
    }

    /**
     * @param  array<string, mixed>  $raw
     */
    private function processMessage(
        array $raw,
        ImportDiscordMessageAction $messageAction,
        ImportDiscordReactionsAction $reactionsAction,
        ImportDiscordVoiceLogAction $voiceAction,
        ImportDiscordModerationEventAction $moderationAction,
    ): void {
        $dto = DiscordMessageDTO::fromDump($raw);
        $message = $messageAction->handle(
            $dto,
            $this->tenantId
        );

        $reactions = DiscordMessageReactionDTO::fromDumpMessage($raw);
        if ($reactions !== []) {
            $reactionsAction->handle($message, $reactions, $this->tenantId);
        }

        $voiceDto = DiscordVoiceLogDTO::fromDump($raw);
        if ($voiceDto instanceof DiscordVoiceLogDTO) {
            $voiceAction->handle($voiceDto, $this->tenantId, $this->channelMap);
        }

        $moderationDto = DiscordModerationEventDTO::fromDump($raw);
        if ($moderationDto instanceof DiscordModerationEventDTO) {
            $moderationAction->handle($moderationDto, $this->tenantId, $message->id);
        }
    }
}
