package app

import (
	"context"
	"io"
	"os"
	"path/filepath"

	"github.com/angelmsger/wecom-channel-cli/internal/config"
	"github.com/angelmsger/wecom-channel-cli/pkg/apiclient"
	e "github.com/angelmsger/wecom-channel-cli/pkg/errors"
	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"
)

func readMedia(cmd *cobra.Command, kind, path, name string) (*apiclient.MediaUpload, error) {
	var src io.Reader = cmd.InOrStdin()
	if path != "-" {
		f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
		if err != nil {
			return nil, e.New(e.CategoryUsage, "MEDIA_READ_FAILED", "Choose a readable local file with --file, or use --file - --name NAME for stdin.")
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil || !st.Mode().IsRegular() {
			return nil, e.New(e.CategoryUsage, "MEDIA_READ_FAILED", "The selected path must be a regular file.")
		}
		src = f
		if name == "" {
			name = filepath.Base(path)
		}
	}
	return apiclient.PrepareMedia(kind, name, src)
}

func (s *appState) mediaCommands(rt profileRuntime) *cobra.Command {
	group := &cobra.Command{Use: "media", Short: "Prepare temporary media for channel posts and replies"}
	var bot, kind, path, name string
	var dry, yes bool
	c := &cobra.Command{
		Use: "upload", Short: "Operator-only: upload one temporary asset and return its three-day media_id",
		Args:    cobra.NoArgs,
		Example: "  wecom-channel-cli media upload --type image --file chart.png --dry-run\n  wecom-channel-cli media upload --type image --file chart.png --yes",
		RunE: func(cmd *cobra.Command, _ []string) error {
			dir, err := s.profileOperatorDir(cmd)
			if err != nil {
				return err
			}
			if !dry {
				if err := s.guard("media upload"); err != nil {
					return err
				}
				if !yes {
					return e.New(e.CategoryPermission, "CONFIRM_REQUIRED", "Uploading transfers the selected file to WeCom. Confirm with --yes or preview with --dry-run.")
				}
			}
			p, found, err := config.LoadProfile(dir, false)
			if err != nil {
				return err
			}
			if !cmd.Flags().Changed("bot-id") {
				bot = p.Bot
			}
			if !apiclient.Identifier(bot, 256) {
				return e.New(e.CategoryUsage, "BOT_ID_REQUIRED", "Select the upload bot with --bot-id or run connect to save an operator profile.")
			}
			if found && p.Bot != bot {
				return e.New(e.CategoryConfig, "BOT_ID_MISMATCH", "The selected bot differs from this profile. Use its matching --config-dir.")
			}
			media, err := readMedia(cmd, kind, path, name)
			if err != nil {
				return err
			}
			if dry {
				return s.emit(cmd, map[string]any{"dry_run": true, "bot_id": bot, "upload": media.Info()})
			}
			secret, _, err := loadProfileSecret(cmd, bot, rt.credentials(dir), false)
			if err != nil {
				return err
			}
			api, err := rt.client(bot, secret, p.TransportConfig())
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), s.timeout)
			defer cancel()
			result, err := api.UploadMedia(ctx, media)
			if err != nil {
				return err
			}
			return s.emit(cmd, apiclient.Untrusted(result, "", "", ""))
		},
	}
	c.Flags().StringVar(&bot, "bot-id", "", "Bot ID for the upload (defaults to the connected operator profile)")
	c.Flags().StringVar(&kind, "type", "", "Temporary media type: image, file, voice or video; channel messages reference image or file")
	c.Flags().StringVar(&path, "file", "", "Local file path, or - for stdin with --name")
	c.Flags().StringVar(&name, "name", "", "Filename sent to WeCom (defaults to the local basename; required for stdin)")
	c.Flags().BoolVar(&yes, "yes", false, "Confirm this file transfer to WeCom")
	c.Flags().BoolVar(&dry, "dry-run", false, "Inspect the upload name, size, chunk count and checksum offline")
	group.AddCommand(c)
	return group
}
