package tobsky

import (
	"bytes"
	"io"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	appbsky "github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/atproto/atdata"
	lexutil "github.com/bluesky-social/indigo/lex/util"
	"github.com/bluesky-social/indigo/util"
	cbg "github.com/whyrusleeping/cbor-gen"
)

// CckvRecord is Rec plus a `cckv` field naming the concrnt resource it was
// exported from (hinted form, cckv://<ccid>@<domain>/<key>), so any atproto
// consumer can treat the record and its concrnt original as one. The field
// is outside the app.bsky lexicons; indigo's generated encoders cannot carry
// it, hence the re-encode through generic data.
type CckvRecord struct {
	Rec  cbg.CBORMarshaler
	Cckv string
}

func (r CckvRecord) MarshalCBOR(w io.Writer) error {
	var buf bytes.Buffer
	if err := r.Rec.MarshalCBOR(&buf); err != nil {
		return err
	}
	rec, err := atdata.UnmarshalCBOR(buf.Bytes())
	if err != nil {
		return err
	}
	rec["cckv"] = r.Cckv
	out, err := atdata.MarshalCBOR(rec)
	if err != nil {
		return err
	}
	_, err = w.Write(out)
	return err
}

// StrongRef points at a bsky record (uri + cid).
type StrongRef struct {
	URI string
	CID string
}

func (r StrongRef) lex() *comatproto.RepoStrongRef {
	return &comatproto.RepoStrongRef{Uri: r.URI, Cid: r.CID}
}

// PostOptions carries everything the caller resolved externally: ingested
// image or video blobs, reply refs, the quoted record, and the fallback
// external link used when the text was truncated.
type PostOptions struct {
	CreatedAt time.Time
	Images    []*appbsky.EmbedImages_Image
	// Video is the single ingested mp4 blob. bsky allows one video per post
	// and never alongside images, so when set it takes precedence over Images.
	Video *lexutil.LexBlob
	// VideoAspect is the video's display aspect ratio (from ffprobe); nil
	// omits aspectRatio from the embed.
	VideoAspect *appbsky.EmbedDefs_AspectRatio
	Reply       *ReplyRefs
	Quote       *StrongRef
	// TruncatedLink renders an external card linking back to the full post on
	// concrnt. Only used when parts.Truncated and no other embed competes.
	TruncatedLink *ExternalLink
}

type ReplyRefs struct {
	Root   StrongRef
	Parent StrongRef
}

type ExternalLink struct {
	URI         string
	Title       string
	Description string
}

// AssemblePost builds the final app.bsky.feed.post record. Embed precedence:
// video > images > quote > truncation link (media and quotes are the post's
// own content; the truncation link is only a courtesy pointer). A quote
// combines with media via recordWithMedia.
func AssemblePost(parts PostParts, opts PostOptions) *appbsky.FeedPost {
	post := &appbsky.FeedPost{
		LexiconTypeID: "app.bsky.feed.post",
		Text:          parts.Text,
		Facets:        parts.Facets,
		CreatedAt:     opts.CreatedAt.UTC().Format(util.ISO8601),
	}

	if opts.Reply != nil {
		post.Reply = &appbsky.FeedPost_ReplyRef{
			Root:   opts.Reply.Root.lex(),
			Parent: opts.Reply.Parent.lex(),
		}
	}

	switch {
	case opts.Video != nil && opts.Quote != nil:
		post.Embed = &appbsky.FeedPost_Embed{
			EmbedRecordWithMedia: &appbsky.EmbedRecordWithMedia{
				LexiconTypeID: "app.bsky.embed.recordWithMedia",
				Record: &appbsky.EmbedRecord{
					LexiconTypeID: "app.bsky.embed.record",
					Record:        opts.Quote.lex(),
				},
				Media: &appbsky.EmbedRecordWithMedia_Media{
					EmbedVideo: videoEmbed(opts.Video, opts.VideoAspect),
				},
			},
		}
	case opts.Video != nil:
		post.Embed = &appbsky.FeedPost_Embed{
			EmbedVideo: videoEmbed(opts.Video, opts.VideoAspect),
		}
	case len(opts.Images) > 0 && opts.Quote != nil:
		post.Embed = &appbsky.FeedPost_Embed{
			EmbedRecordWithMedia: &appbsky.EmbedRecordWithMedia{
				LexiconTypeID: "app.bsky.embed.recordWithMedia",
				Record: &appbsky.EmbedRecord{
					LexiconTypeID: "app.bsky.embed.record",
					Record:        opts.Quote.lex(),
				},
				Media: &appbsky.EmbedRecordWithMedia_Media{
					EmbedImages: &appbsky.EmbedImages{
						LexiconTypeID: "app.bsky.embed.images",
						Images:        opts.Images,
					},
				},
			},
		}
	case len(opts.Images) > 0:
		post.Embed = &appbsky.FeedPost_Embed{
			EmbedImages: &appbsky.EmbedImages{
				LexiconTypeID: "app.bsky.embed.images",
				Images:        opts.Images,
			},
		}
	case opts.Quote != nil:
		post.Embed = &appbsky.FeedPost_Embed{
			EmbedRecord: &appbsky.EmbedRecord{
				LexiconTypeID: "app.bsky.embed.record",
				Record:        opts.Quote.lex(),
			},
		}
	case parts.Truncated && opts.TruncatedLink != nil:
		post.Embed = &appbsky.FeedPost_Embed{
			EmbedExternal: &appbsky.EmbedExternal{
				LexiconTypeID: "app.bsky.embed.external",
				External: &appbsky.EmbedExternal_External{
					Uri:         opts.TruncatedLink.URI,
					Title:       opts.TruncatedLink.Title,
					Description: opts.TruncatedLink.Description,
				},
			},
		}
	}

	return post
}

func videoEmbed(blob *lexutil.LexBlob, aspect *appbsky.EmbedDefs_AspectRatio) *appbsky.EmbedVideo {
	return &appbsky.EmbedVideo{
		LexiconTypeID: "app.bsky.embed.video",
		Video:         blob,
		AspectRatio:   aspect,
	}
}

// BuildLike builds an app.bsky.feed.like record.
func BuildLike(subject StrongRef, createdAt time.Time) *appbsky.FeedLike {
	return &appbsky.FeedLike{
		LexiconTypeID: "app.bsky.feed.like",
		Subject:       subject.lex(),
		CreatedAt:     createdAt.UTC().Format(util.ISO8601),
	}
}

// BuildRepost builds an app.bsky.feed.repost record.
func BuildRepost(subject StrongRef, createdAt time.Time) *appbsky.FeedRepost {
	return &appbsky.FeedRepost{
		LexiconTypeID: "app.bsky.feed.repost",
		Subject:       subject.lex(),
		CreatedAt:     createdAt.UTC().Format(util.ISO8601),
	}
}

// BuildFollow builds an app.bsky.graph.follow record.
func BuildFollow(subjectDID string, createdAt time.Time) *appbsky.GraphFollow {
	return &appbsky.GraphFollow{
		LexiconTypeID: "app.bsky.graph.follow",
		Subject:       subjectDID,
		CreatedAt:     createdAt.UTC().Format(util.ISO8601),
	}
}

// BuildProfile builds an app.bsky.actor.profile record from concrnt profile
// fields. avatar may be nil.
func BuildProfile(displayName, description string, avatar *lexutil.LexBlob) *appbsky.ActorProfile {
	p := &appbsky.ActorProfile{
		LexiconTypeID: "app.bsky.actor.profile",
	}
	if displayName != "" {
		p.DisplayName = &displayName
	}
	if description != "" {
		p.Description = &description
	}
	if avatar != nil {
		p.Avatar = avatar
	}
	return p
}
